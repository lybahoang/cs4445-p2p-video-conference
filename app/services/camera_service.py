"""Sends our camera to the other peers and receives theirs.

    sending:    camera -> resize -> JPEG -> fragments -> PacketRouter
    receiving:  PacketRouter -> reassemble -> decode JPEG -> UI

Every image is a complete JPEG and does not depend on earlier ones. This needs
more bandwidth than a real video codec, but a lost image never damages the
next one.

Reading from a camera blocks, and it would freeze the window if it ran in the
event loop. All camera work therefore runs in a worker thread.
"""
import asyncio
import csv
import sys
import threading
import time
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import cv2
import numpy as np

from app.config import (CAMERA_FPS, CAMERA_GRAB_PAUSE, CAMERA_HEIGHT,
                        CAMERA_INDEX, CAMERA_JPEG_QUALITY, CAMERA_MAX_FAILURES,
                        CAMERA_METRICS_CSV_PATH, CAMERA_RETRY_PAUSE,
                        CAMERA_STOP_TIMEOUT, CAMERA_WIDTH)
from app.protocol.fragmentation import Reassembler
from app.protocol.packet import Packet, PacketType, is_newer
from app.protocol.packet_router import PacketRouter
from app.services.media_state_service import Media, MediaStateService


class CameraError(Exception):
    """The camera cannot be opened or has stopped working."""


@dataclass(frozen=True)
class VideoFrame:
    """One image that is ready to be shown.

    Attributes:
        width: Width in pixels.
        height: Height in pixels.
        data: 3 bytes per pixel in the order blue, green, red (as in OpenCV).
    """
    width: int
    height: int
    data: bytes


@dataclass(frozen=True)
class CameraMetric:
    """How well we received the video of one peer, one row of the CSV file.

    Attributes:
        timestamp: When we stopped receiving from this peer (UTC).
        local_sender_id: Our own sender_id.
        remote_sender_id: The peer whose camera we watched.
        images_shown: Images that arrived completely.
        images_dropped: Images that were sent but lost or incomplete.
        images_per_second: Average rate while the camera of the peer was on.
    """
    timestamp: str
    local_sender_id: int
    remote_sender_id: int
    images_shown: int
    images_dropped: int
    images_per_second: str


class ReceivedVideo:
    """What we know about the incoming video of one peer."""

    def __init__(self) -> None:
        """Start before the first image."""
        self.reassembler = Reassembler()
        self._last_time: float | None = None  # of the previous image
        self._intervals = 0    # number of measured gaps between two images
        self._seconds = 0.0    # sum of these gaps

    def count_image(self) -> None:
        """Measure the time since the previous image."""
        now = time.monotonic()
        if self._last_time is not None:
            self._intervals += 1
            self._seconds += now - self._last_time
        self._last_time = now

    def pause(self) -> None:
        """The camera is off, so this time must not lower the average."""
        self._last_time = None

    @property
    def images_per_second(self) -> float:
        """Average rate, or 0 if there were fewer than two images."""
        return self._intervals / self._seconds if self._seconds else 0.0


class CameraService:
    """Captures, sends, receives and decodes camera images."""

    def __init__(
        self,
        router: PacketRouter,
        media_state: MediaStateService,
        get_peer_ids: Callable[[], list[int]],
    ) -> None:
        """Register for VIDEO packets. The camera stays off.

        Args:
            router: Used to send and receive packets.
            media_state: Tells the others whether our camera is on.
            get_peer_ids: Returns the sender_ids of all connected peers.
        """
        self._router = router
        self._media_state = media_state
        self._get_peer_ids = get_peer_ids
        self._in_room = False  # the camera can only be on inside a room
        self._task: asyncio.Task | None = None
        self._stop = threading.Event()  # replaced by a new one in start()
        self._videos: dict[int, ReceivedVideo] = {}  # by sender_id
        self._metrics: list[CameraMetric] = []
        # When each peer last said "my camera is off" (its own timestamp).
        self._off_since: dict[int, int] = {}
        # Set by the UI. A frame of None means "camera off".
        self.on_frame: Callable[[int, VideoFrame | None], None] | None = None
        # Called with a message if our camera fails while it is on.
        self.on_error: Callable[[str], None] | None = None
        router.register(PacketType.VIDEO, self._handle_video)
        media_state.add_listener(self._handle_media_state)

    @property
    def is_on(self) -> bool:
        """True from the start of start() until the camera is switched off."""
        return self._task is not None

    def enter_room(self) -> None:
        """Allow the camera to be switched on. It stays off for now."""
        self._in_room = True

    async def leave_room(self) -> None:
        """Switch the camera off and keep it off until the next room.

        Leaving takes some time. Without this lock, a click on the camera
        button in that time would switch the camera on again unnoticed.
        """
        self._in_room = False
        await self.stop()

    async def start(self) -> None:
        """Switch our camera on and begin to send.

        Does nothing if it is already on, or if we are not in a room.

        Raises:
            CameraError: There is no camera, or another program is using it.
        """
        if self._task or not self._in_room:
            return
        self._stop = threading.Event()
        opened = asyncio.get_running_loop().create_future()
        self._task = asyncio.create_task(self._run(self._stop, opened))
        await opened

    async def stop(self) -> None:
        """Switch our camera off. Does nothing if it is already off.

        A camera driver that hangs must not keep the user in the meeting, so
        we wait only for a limited time. The worker releases the camera
        itself as soon as it can.
        """
        task, self._task = self._task, None
        if not task:
            return
        self._stop.set()
        await asyncio.wait({task}, timeout=CAMERA_STOP_TIMEOUT)
        await self._announce_off()

    def forget(self, peer_id: int) -> None:
        """Forget a peer that left; its sender_id may get a new owner.

        The numbers about its video are kept for export_metrics().

        Args:
            peer_id: sender_id of the peer.
        """
        video = self._videos.pop(peer_id, None)
        if video and video.reassembler.completed:
            self._metrics.append(CameraMetric(
                timestamp=datetime.now(timezone.utc).isoformat(),
                local_sender_id=self._router.local_id,
                remote_sender_id=peer_id,
                images_shown=video.reassembler.completed,
                images_dropped=video.reassembler.dropped,
                images_per_second=f"{video.images_per_second:.2f}",
            ))
        self._off_since.pop(peer_id, None)
        if self.on_frame:
            self.on_frame(peer_id, None)

    def forget_all(self) -> None:
        """Forget every peer; the next room gives their sender_ids to others.

        Must run after the connections are closed. A packet that arrives
        later would otherwise be remembered again.
        """
        for peer_id in {*self._videos, *self._off_since}:
            self.forget(peer_id)

    def export_metrics(self, filepath: str = CAMERA_METRICS_CSV_PATH) -> None:
        """Add one row per received video to the CSV file. Older rows stay.

        Args:
            filepath: The CSV file.
        """
        if not self._metrics:
            return
        is_new = not Path(filepath).exists()
        try:
            with open(filepath, "a", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(
                    file, [field.name for field in fields(CameraMetric)])
                if is_new:
                    writer.writeheader()
                writer.writerows(asdict(metric) for metric in self._metrics)
        except OSError as error:
            # For example, the file is still open in Excel.
            print(f"Could not save {filepath}: {error}")
            return
        self._metrics.clear()

    async def _run(self, stop: threading.Event, opened: asyncio.Future) -> None:
        """Own the camera from opening to releasing (background task).

        Args:
            stop: Set by stop(). Each run has its own event, so a run that is
                slow to finish is not revived by the next start().
            opened: Receives the result that start() is waiting for.
        """
        try:
            camera = await asyncio.to_thread(self._open_camera)
            try:
                opened.set_result(None)
                if not stop.is_set():
                    await self._media_state.set_local(Media.CAMERA, True)
                    await self._send_frames(camera, stop)
            finally:
                await asyncio.to_thread(camera.release)
        except Exception as error:
            # Nobody waits for this task, so an exception would stay unseen
            # and the window would still say that the camera is on.
            if not isinstance(error, CameraError):
                error = CameraError(f"Unexpected camera problem: {error!r}")
            await self._handle_failure(error, stop, opened)

    async def _handle_failure(
        self, error: CameraError, stop: threading.Event, opened: asyncio.Future
    ) -> None:
        """Switch the camera off after a problem and report it once.

        Args:
            error: What went wrong.
            stop: The event of the run that failed.
            opened: The future of the run that failed.
        """
        if stop.is_set():
            # The user has already switched the camera off or left the room,
            # so the problem does not matter any more.
            if not opened.done():
                opened.set_result(None)
            return
        self._task = None
        if not opened.done():
            opened.set_exception(error)  # start() raises it
            return
        await self._announce_off()
        if self.on_error:
            self.on_error(str(error))

    async def _send_frames(
        self, camera: cv2.VideoCapture, stop: threading.Event
    ) -> None:
        """Capture and send images until the camera is stopped.

        Args:
            camera: The open camera.
            stop: Ends the loop.

        Raises:
            CameraError: The camera does not deliver images any more.
        """
        next_time = time.monotonic()
        while not stop.is_set():
            result = await asyncio.to_thread(
                self._capture, camera, next_time, stop)
            if result is None or stop.is_set():
                return
            frame, jpeg = result
            # If we are late, continue from now instead of catching up.
            next_time = max(next_time + 1 / CAMERA_FPS, time.monotonic())
            if self.on_frame:
                self.on_frame(self._router.local_id, frame)  # our preview
            await self._send(jpeg)

    async def _send(self, jpeg: bytes) -> None:
        """Send one image to every connected peer.

        Args:
            jpeg: The compressed image.
        """
        peer_ids = self._get_peer_ids()
        if not peer_ids:
            return
        try:
            packets = self._router.new_fragments(PacketType.VIDEO, jpeg)
        except ValueError:
            return  # the image is too large for 255 fragments; skip it
        for packet in packets:
            for peer_id in peer_ids:
                await self._router.send(peer_id, packet)

    async def _announce_off(self) -> None:
        """Tell the peers and our own UI that our camera is off."""
        await self._media_state.set_local(Media.CAMERA, False)
        if self.on_frame:
            self.on_frame(self._router.local_id, None)

    def _handle_video(self, peer_id: int, packet: Packet) -> None:
        """Collect fragments and show each image that is complete.

        Args:
            peer_id: sender_id of the peer.
            packet: One VIDEO fragment.
        """
        off_since = self._off_since.get(peer_id)
        if off_since is not None and not is_newer(
                packet.timestamp, off_since, 32):
            return  # a late packet from before the camera was switched off
        video = self._videos.setdefault(peer_id, ReceivedVideo())
        jpeg = video.reassembler.add(packet)
        if not jpeg:
            return  # not complete yet, or too old
        video.count_image()
        frame = self._decode(jpeg)
        if frame and self.on_frame:
            self.on_frame(peer_id, frame)

    def _handle_media_state(
        self, peer_id: int, media: Media, timestamp: int
    ) -> None:
        """Clear the picture of a peer that switched its camera off.

        Args:
            peer_id: sender_id of the peer.
            media: What the peer has switched on.
            timestamp: When the peer sent this state.
        """
        if Media.CAMERA in media:
            self._off_since.pop(peer_id, None)
            return
        self._off_since[peer_id] = timestamp
        if peer_id in self._videos:
            self._videos[peer_id].pause()
        if self.on_frame:
            self.on_frame(peer_id, None)

    @staticmethod
    def _open_camera() -> cv2.VideoCapture:
        """Open the camera (runs in a worker thread; may take seconds).

        Returns:
            The open camera.

        Raises:
            CameraError: The camera cannot be opened.
        """
        # On Windows, DirectShow opens much faster than OpenCV's default.
        backend = cv2.CAP_DSHOW if sys.platform == "win32" else cv2.CAP_ANY
        camera = cv2.VideoCapture(CAMERA_INDEX, backend)
        if camera.isOpened():
            return camera
        camera.release()
        message = ("Could not open the camera. Check that it is connected "
                   "and that no other program is using it.")
        if sys.platform == "darwin":
            # The first attempt fails while macOS is still asking the user.
            message += (" Also allow the camera in System Settings > Privacy "
                        "& Security > Camera, then try again.")
        raise CameraError(message)

    @staticmethod
    def _capture(
        camera: cv2.VideoCapture, not_before: float, stop: threading.Event
    ) -> tuple[VideoFrame, bytes] | None:
        """Take one image (runs in a worker thread).

        Most cameras deliver 30 images per second and keep unread ones in a
        buffer. We send fewer, so we must read and discard the images in
        between; otherwise our video would lag further and further behind.

        Args:
            camera: The open camera.
            not_before: time.monotonic() value at which the image is due.
            stop: Ends the waiting early.

        Returns:
            The image for our preview and the same image as JPEG, or None if
            `stop` was set.

        Raises:
            CameraError: CAMERA_MAX_FAILURES attempts in a row have failed.
        """
        failures = 0
        while not stop.is_set():
            ok = camera.grab()
            if ok and time.monotonic() < not_before:
                failures = 0
                # Some drivers do not wait for a new image in grab(). Without
                # this pause the loop would use a whole CPU core.
                stop.wait(CAMERA_GRAB_PAUSE)
                continue
            if ok:
                ok, image = camera.retrieve()
            if ok:
                return CameraService._compress(image)
            failures += 1
            if failures >= CAMERA_MAX_FAILURES:
                raise CameraError("The camera has stopped working.")
            stop.wait(CAMERA_RETRY_PAUSE)
        return None

    @staticmethod
    def _compress(image: np.ndarray) -> tuple[VideoFrame, bytes]:
        """Scale an image down and compress it.

        Args:
            image: Image from the camera, shape (height, width, 3).

        Returns:
            The smaller image for our preview, and the same image as JPEG.

        Raises:
            CameraError: The image cannot be compressed.
        """
        height, width = image.shape[:2]
        # Fit into the configured size, keep the proportions, never enlarge.
        scale = min(CAMERA_WIDTH / width, CAMERA_HEIGHT / height, 1)
        if scale < 1:
            image = cv2.resize(
                image, (round(width * scale), round(height * scale)),
                interpolation=cv2.INTER_AREA)
        ok, jpeg = cv2.imencode(
            ".jpg", image, [cv2.IMWRITE_JPEG_QUALITY, CAMERA_JPEG_QUALITY])
        if not ok:
            raise CameraError("Could not compress the camera image.")
        return CameraService._to_frame(image), jpeg.tobytes()

    @staticmethod
    def _decode(jpeg: bytes) -> VideoFrame | None:
        """Decompress a received image.

        Args:
            jpeg: Data from another peer, so it may be invalid.

        Returns:
            The image, or None if the data is not an image.
        """
        try:
            image = cv2.imdecode(
                np.frombuffer(jpeg, np.uint8), cv2.IMREAD_COLOR)
        except cv2.error:
            return None
        return None if image is None else CameraService._to_frame(image)

    @staticmethod
    def _to_frame(image: np.ndarray) -> VideoFrame:
        """Convert an OpenCV image so that the UI does not need OpenCV.

        Args:
            image: Array of shape (height, width, 3).

        Returns:
            The same image as VideoFrame.
        """
        height, width = image.shape[:2]
        return VideoFrame(width, height, image.tobytes())
