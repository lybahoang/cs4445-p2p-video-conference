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
import sys
import threading
import time
from dataclasses import dataclass
from typing import Callable

import cv2
import numpy as np

from app.config import (CAMERA_FPS, CAMERA_HEIGHT, CAMERA_INDEX,
                        CAMERA_JPEG_QUALITY, CAMERA_STOP_TIMEOUT, CAMERA_WIDTH)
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
        self._task: asyncio.Task | None = None
        self._stop = threading.Event()  # replaced by a new one in start()
        self._reassemblers: dict[int, Reassembler] = {}  # by sender_id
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

    async def start(self) -> None:
        """Switch our camera on and begin to send.

        Does nothing if it is already on.

        Raises:
            CameraError: There is no camera, or another program is using it.
        """
        if self._task:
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

        Args:
            peer_id: sender_id of the peer.
        """
        self._reassemblers.pop(peer_id, None)
        self._off_since.pop(peer_id, None)
        if self.on_frame:
            self.on_frame(peer_id, None)

    async def _run(self, stop: threading.Event, opened: asyncio.Future) -> None:
        """Own the camera from opening to releasing (background task).

        Args:
            stop: Set by stop(). Each run has its own event, so a run that is
                slow to finish is not revived by the next start().
            opened: Receives the result that start() is waiting for.
        """
        camera = await asyncio.to_thread(self._open_camera)
        try:
            if camera is None:
                if self._stop is stop:
                    self._task = None
                opened.set_exception(CameraError(
                    "Could not open the camera. Check that it is connected "
                    "and that no other program is using it."))
                return
            opened.set_result(None)
            if stop.is_set():
                return
            await self._media_state.set_local(Media.CAMERA, True)
            await self._send_frames(camera, stop)
        finally:
            if camera is not None:
                await asyncio.to_thread(camera.release)

    async def _send_frames(
        self, camera: cv2.VideoCapture, stop: threading.Event
    ) -> None:
        """Capture and send images until the camera is stopped or fails.

        Args:
            camera: The open camera.
            stop: Ends the loop.
        """
        next_time = time.monotonic()
        while not stop.is_set():
            result = await asyncio.to_thread(
                self._capture, camera, next_time, stop)
            if stop.is_set():
                return
            if result is None:
                self._task = None
                await self._announce_off()
                if self.on_error:
                    self.on_error("The camera has stopped working.")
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
        jpeg = self._reassemblers.setdefault(peer_id, Reassembler()).add(packet)
        frame = self._decode(jpeg) if jpeg else None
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
        if self.on_frame:
            self.on_frame(peer_id, None)

    @staticmethod
    def _open_camera() -> cv2.VideoCapture | None:
        """Open the camera (runs in a worker thread; may take seconds).

        Returns:
            The open camera, or None if that is not possible.
        """
        # On Windows, DirectShow opens much faster than OpenCV's default.
        backend = cv2.CAP_DSHOW if sys.platform == "win32" else cv2.CAP_ANY
        camera = cv2.VideoCapture(CAMERA_INDEX, backend)
        if not camera.isOpened():
            camera.release()
            return None
        return camera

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
            the camera does not deliver images any more.
        """
        while True:
            if not camera.grab():
                return None
            if time.monotonic() >= not_before or stop.is_set():
                break
        ok, image = camera.retrieve()
        if not ok:
            return None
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
            return None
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
