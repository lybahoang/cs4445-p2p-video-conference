"""Screen-sharing capture, encoding, arbitration, and decoding (UC7).

This module deliberately does not import PyQt. The UI receives plain
MonitorInfo and ScreenFrame objects through callbacks.

Why capture, encoding, and decoding run in worker threads:
    Qt and asyncio share a single event loop. Grabbing a monitor, scaling it,
    or compressing/decompressing JPEG on that loop would stall everything else,
    including PONG replies. Peers are dropped after 6 seconds of silence (UC3),
    so blocking the loop can disconnect the user from the meeting.

Why mss lives inside a single-worker ThreadPoolExecutor:
    On Windows and some Linux setups, mss holds thread-local display handles.
    Creating, using, and closing the mss instance on the same dedicated worker
    thread avoids cross-thread crashes and keeps capture serialized.
"""
import asyncio
import io
import os
import time
from concurrent.futures import ThreadPoolExecutor
from enum import Enum
from typing import Callable, Protocol

from PIL import Image

from app.config import (SCREEN_FPS, SCREEN_JPEG_MIN_QUALITY,
                        SCREEN_JPEG_QUALITY, SCREEN_MAX_DECODE_HEIGHT,
                        SCREEN_MAX_DECODE_PIXELS, SCREEN_MAX_DECODE_WIDTH,
                        SCREEN_MAX_WIDTH, SCREEN_PACING_RATIO,
                        SCREEN_QUALITY_RECOVER_RATIO, SCREEN_QUALITY_STEP_DOWN,
                        SCREEN_QUALITY_STEP_UP, SCREEN_TARGET_BYTES,
                        SCREEN_UNCHANGED_INTERVAL)
from app.models import MonitorInfo, ScreenFrame
from app.protocol.fragments import MAX_MESSAGE_SIZE
from app.protocol.packet import PacketType
from app.protocol.packet_router import PacketRouter
from app.services.media_state_service import BIT_SCREEN, MediaStateService

WAYLAND_BLACK_ERROR = (
    "Screen capture is blocked by Wayland. Please use an X11 session, "
    "Windows or macOS to share your screen. You can still view other "
    "people's screens."
)


def _is_wayland_session() -> bool:
    """Return True if the current desktop session appears to be Wayland.

    Returns:
        True when XDG_SESSION_TYPE is "wayland" or WAYLAND_DISPLAY is set.
    """
    return (
        os.environ.get("XDG_SESSION_TYPE", "").lower() == "wayland"
        or bool(os.environ.get("WAYLAND_DISPLAY"))
    )


def _is_all_black(image: Image.Image) -> bool:
    """Check whether every pixel in an RGB image is completely black.

    Args:
        image: RGB PIL image to inspect.

    Returns:
        True if every pixel is (0, 0, 0), False otherwise.
    """
    return image.getbbox() is None


class ScreenShareError(Exception):
    """Base error for screen-sharing operations."""


class AlreadySharingError(ScreenShareError):
    """Another participant is already sharing their screen (UC7 A2)."""

    def __init__(self, sharer_id: int) -> None:
        """Record which sender_id currently holds the share lock.

        Args:
            sharer_id: sender_id of the active sharer.
        """
        self.sharer_id = sharer_id
        super().__init__(f"Peer {sharer_id} is already sharing their screen.")


class ScreenCaptureError(ScreenShareError):
    """The OS refused access to the screen or the monitor is unavailable."""


class ScreenCapturer(Protocol):
    """Minimal interface for monitor enumeration and capture (fakeable in tests)."""

    def list_monitors(self) -> list[MonitorInfo]:
        """Return all individual monitors, excluding any combined desktop."""

    def grab(self, monitor_index: int) -> Image.Image:
        """Capture one monitor as a PIL Image."""

    def close(self) -> None:
        """Release any OS capture handles held on the worker thread."""


class MssScreenCapturer:
    """Captures physical monitors using mss on a single dedicated worker thread."""

    def __init__(self) -> None:
        """Defer creating mss.mss() until the first call on the worker thread."""
        self._sct = None

    def _reset_sct(self):
        """Recreate the mss handle so plugged/unplugged monitors stay accurate.

        Returns:
            A fresh mss instance bound to the calling worker thread.
        """
        import mss  # local import keeps tests fast when a fake capturer is used

        self.close()
        self._sct = mss.mss()
        return self._sct

    def _get_sct(self):
        """Return the current mss handle, creating it on this thread if needed."""
        if self._sct is None:
            return self._reset_sct()
        return self._sct

    def list_monitors(self) -> list[MonitorInfo]:
        """List individual monitors. monitors[0] (all combined) is excluded.

        Returns:
            One MonitorInfo per physical monitor, numbered starting from 1.

        Raises:
            ScreenCaptureError: Monitor enumeration failed.
        """
        try:
            sct = self._reset_sct()
            return [
                MonitorInfo(
                    index=index,
                    width=int(mon["width"]),
                    height=int(mon["height"]),
                    left=int(mon.get("left", 0)),
                    top=int(mon.get("top", 0)),
                )
                for index, mon in enumerate(sct.monitors[1:], start=1)
            ]
        except Exception as error:
            raise ScreenCaptureError(
                f"Could not list monitors: {error}") from error

    def grab(self, monitor_index: int) -> Image.Image:
        """Capture one physical monitor as an RGB PIL Image.

        Args:
            monitor_index: 1-based index returned by list_monitors().

        Returns:
            RGB image of the monitor.

        Raises:
            ScreenCaptureError: Monitor is invalid or capture failed.
        """
        try:
            sct = self._get_sct()
            if not 1 <= monitor_index < len(sct.monitors):
                raise ScreenCaptureError(
                    f"Monitor {monitor_index} is no longer available.")
            raw = sct.grab(sct.monitors[monitor_index])
            return Image.frombytes("RGB", raw.size, raw.bgra, "raw", "BGRX")
        except ScreenCaptureError:
            raise
        except Exception as error:
            raise ScreenCaptureError(
                f"Could not capture monitor {monitor_index}: {error}") from error

    def close(self) -> None:
        """Close the mss handle if one was opened on this thread."""
        if self._sct is not None:
            try:
                self._sct.close()
            except Exception:
                pass
            self._sct = None


def scale_and_encode(
    image: Image.Image,
    quality: int,
    max_width: int = SCREEN_MAX_WIDTH,
) -> bytes:
    """Scale an image down if wider than `max_width` and encode it as JPEG.

    Never enlarges smaller images. If the encoded result exceeds the
    255-fragment UDP limit (MAX_MESSAGE_SIZE), retries with progressively
    lower quality down to SCREEN_JPEG_MIN_QUALITY.

    Args:
        image: Source PIL image.
        quality: Starting JPEG quality (1-95).
        max_width: Maximum allowed width in pixels.

    Returns:
        JPEG bytes (check length <= MAX_MESSAGE_SIZE before sending).
    """
    rgb = image.convert("RGB")
    if max_width > 0 and rgb.width > max_width:
        new_height = max(1, round(rgb.height * (max_width / rgb.width)))
        rgb = rgb.resize((max_width, new_height), Image.Resampling.LANCZOS)

    attempt_quality = max(SCREEN_JPEG_MIN_QUALITY, int(quality))
    while True:
        buffer = io.BytesIO()
        rgb.save(buffer, format="JPEG", quality=attempt_quality)
        data = buffer.getvalue()
        if len(data) <= MAX_MESSAGE_SIZE:
            return data
        if attempt_quality <= SCREEN_JPEG_MIN_QUALITY:
            return data
        attempt_quality = max(
            SCREEN_JPEG_MIN_QUALITY,
            attempt_quality - SCREEN_QUALITY_STEP_DOWN,
        )


def decode_jpeg(data: bytes) -> ScreenFrame | None:
    """Validate and decode untrusted JPEG bytes into packed RGB pixel data.

    Header dimensions are checked before loading pixels so crafted or broken
    datagrams cannot crash the app or exhaust memory.

    Args:
        data: Reassembled bytes received over UDP.

    Returns:
        A ScreenFrame on success, or None if the bytes are invalid or unsafe.
    """
    if not data:
        return None
    try:
        with Image.open(io.BytesIO(data)) as image:
            if image.format != "JPEG":
                return None
            width, height = image.size
            if width <= 0 or height <= 0:
                return None
            if (width > SCREEN_MAX_DECODE_WIDTH
                    or height > SCREEN_MAX_DECODE_HEIGHT
                    or width * height > SCREEN_MAX_DECODE_PIXELS):
                return None
            rgb = image.convert("RGB")
            return ScreenFrame(
                width=rgb.width,
                height=rgb.height,
                rgb_bytes=rgb.tobytes(),
            )
    except Exception:
        return None


class _ShareState(str, Enum):
    """Explicit local sharing lifecycle (avoids overlapping booleans)."""
    IDLE = "idle"
    STARTING = "starting"
    SHARING = "sharing"


class ScreenService:
    """Coordinates local screen capture, UDP sending, viewing, and arbitration."""

    def __init__(
        self,
        router: PacketRouter,
        media_state: MediaStateService,
        capturer: ScreenCapturer | None = None,
    ) -> None:
        """Register handlers with PacketRouter and MediaStateService.

        Args:
            router: PacketRouter for sending/receiving SCREEN messages.
            media_state: Single owner of MEDIA_STATE flags.
            capturer: Optional fake capturer for tests; defaults to mss.
        """
        self._router = router
        self._media_state = media_state
        self._capturer = capturer if capturer is not None else MssScreenCapturer()
        self._state = _ShareState.IDLE
        self._share_generation = 0  # invalidates in-flight start() after stop()
        self._peers: set[int] = set()
        self._quality = SCREEN_JPEG_QUALITY
        self._last_sent_jpeg: bytes | None = None
        self._last_sent_at = 0.0
        self._last_sharer: int | None = None

        self._capture_executor: ThreadPoolExecutor | None = None
        self._decode_executor: ThreadPoolExecutor | None = None
        self._decode_busy = False

        self._capture_task: asyncio.Task | None = None
        self._share_task: asyncio.Task | None = None
        self._decode_task: asyncio.Task | None = None
        self._conflict_tasks: set[asyncio.Task] = set()
        # Single-slot buffer: newer frames overwrite older ones, never queuing.
        self._pending_frame: tuple[int, bytes] | None = None

        # UI callbacks set by MainWindow.
        self.on_sharer_change: Callable[[int | None], None] | None = None
        self.on_frame: Callable[[int, ScreenFrame], None] | None = None
        self.on_error: Callable[[str], None] | None = None
        self.on_conflict: Callable[[int], None] | None = None

        router.register_message(PacketType.SCREEN, self._handle_screen_message)
        media_state.add_listener(self._handle_media_state_change)

    @property
    def is_sharing(self) -> bool:
        """True only while actively capturing and broadcasting the screen."""
        return self._state == _ShareState.SHARING

    @property
    def current_sharer(self) -> int | None:
        """Lowest sender_id currently sharing (local or remote), or None (BR1)."""
        candidates = list(self._media_state.peers_with(BIT_SCREEN))
        if self._state == _ShareState.SHARING and self._router.local_id:
            candidates.append(self._router.local_id)
        return min(candidates) if candidates else None

    def add_peer(self, peer_id: int) -> None:
        """Track a newly connected viewer and force the next frame to be sent.

        Does not clear remote media state because packets from the new peer
        may already have arrived before add_peer() runs.

        Args:
            peer_id: sender_id of the connected peer.
        """
        self._peers.add(peer_id)
        # Ensure a late joiner (UC7 A3) receives the next frame even if the
        # screen image has not changed.
        self._last_sent_jpeg = None

    def remove_peer(self, peer_id: int) -> None:
        """Stop tracking a peer and drop any pending frame belonging to it.

        Args:
            peer_id: sender_id of the departed or resetting peer.
        """
        self._peers.discard(peer_id)
        if self._pending_frame and self._pending_frame[0] == peer_id:
            self._pending_frame = None
        self._notify_sharer_if_changed()

    async def list_monitors(self) -> list[MonitorInfo]:
        """Enumerate individual monitors on the dedicated capture thread.

        Returns:
            List of available physical monitors.

        Raises:
            ScreenCaptureError: The OS could not list monitors.
        """
        loop = asyncio.get_running_loop()
        executor = self._get_capture_executor()
        try:
            return await loop.run_in_executor(executor, self._list_monitors_sync)
        except ScreenCaptureError:
            raise
        except Exception as error:
            raise ScreenCaptureError(
                f"Could not list monitors: {error}") from error

    async def start(self, monitor_index: int) -> bool:
        """Start sharing `monitor_index` after re-checking lock and test capture.

        If stop() or leave_room() runs while the test capture is still in
        flight, sharing will not begin afterwards.

        Args:
            monitor_index: 1-based monitor index from list_monitors().

        Returns:
            True if sharing started (or was already active), False if cancelled
            by stop(), conflict, or another in-flight start().

        Raises:
            AlreadySharingError: Another peer is already sharing (UC7 A2).
            ScreenCaptureError: Test capture failed (UC7 E1); nothing was sent.
        """
        if self._state == _ShareState.SHARING:
            return True
        if self._state == _ShareState.STARTING:
            return False
        other = self._other_sharer()
        if other is not None:
            raise AlreadySharingError(other)

        self._share_generation += 1
        gen = self._share_generation
        self._state = _ShareState.STARTING
        self._quality = SCREEN_JPEG_QUALITY
        self._last_sent_jpeg = None
        self._last_sent_at = 0.0

        capture_task = asyncio.create_task(
            self._capture_and_encode(
                monitor_index,
                self._quality,
                reject_black=_is_wayland_session(),
            )
        )
        self._capture_task = capture_task
        try:
            first_jpeg = await capture_task
        except asyncio.CancelledError:
            if self._share_generation != gen:
                return False
            self._state = _ShareState.IDLE
            raise
        except ScreenCaptureError:
            if self._share_generation == gen:
                self._state = _ShareState.IDLE
            raise
        except Exception as error:
            if self._share_generation == gen:
                self._state = _ShareState.IDLE
            raise ScreenCaptureError(
                f"Could not capture monitor {monitor_index}: {error}") from error
        finally:
            if self._capture_task is capture_task:
                self._capture_task = None

        # Re-check after awaiting the worker thread: stop() or a peer's
        # MEDIA_STATE may have arrived while the test image was captured.
        if self._share_generation != gen or self._state != _ShareState.STARTING:
            return False
        other = self._other_sharer()
        if other is not None:
            self._state = _ShareState.IDLE
            raise AlreadySharingError(other)

        self._state = _ShareState.SHARING
        await self._media_state.set_screen(True)
        if self._share_generation != gen or self._state != _ShareState.SHARING:
            if self._media_state.is_screen_on:
                await self._media_state.set_screen(False)
            return False

        self._notify_sharer_if_changed()
        self._share_task = asyncio.create_task(
            self._share_loop(monitor_index, gen, first_jpeg))
        return True

    async def stop(self) -> None:
        """Stop capturing and clear the local screen-sharing bit.

        Safe to call twice, while idle, or while start() is blocked on a slow
        or stuck monitor capture.
        """
        self._share_generation += 1
        was_sharing = self._state == _ShareState.SHARING
        self._state = _ShareState.IDLE
        self._last_sent_jpeg = None

        current_task = asyncio.current_task()
        to_await: list[asyncio.Task] = []
        for attr in ("_capture_task", "_share_task"):
            task = getattr(self, attr)
            setattr(self, attr, None)
            if task and task is not current_task:
                task.cancel()
                to_await.append(task)
        if to_await:
            await asyncio.gather(*to_await, return_exceptions=True)

        if was_sharing or self._media_state.is_screen_on:
            await self._media_state.set_screen(False)
        self._notify_sharer_if_changed()

    async def reset(self) -> None:
        """Stop sharing, cancel background tasks, and forget all peers."""
        await self.stop()
        pending = list(self._conflict_tasks)
        self._conflict_tasks.clear()
        if self._decode_task:
            pending.append(self._decode_task)
            self._decode_task = None
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        self._pending_frame = None
        self._peers.clear()
        self._quality = SCREEN_JPEG_QUALITY
        self._last_sent_jpeg = None
        self._last_sent_at = 0.0
        self._notify_sharer_if_changed()

    async def close(self) -> None:
        """Reset state and shut down worker threads so the process can exit."""
        await self.reset()
        loop = asyncio.get_running_loop()
        capture_executor = self._capture_executor
        self._capture_executor = None
        if capture_executor is not None:
            close_future = loop.run_in_executor(
                capture_executor, self._capturer.close)
            timed_out = False
            try:
                await asyncio.wait_for(close_future, timeout=1.0)
            except TimeoutError:
                # A stuck OS capture call must not block exiting the app.
                timed_out = True
                close_future.cancel()
            except Exception:
                pass
            capture_executor.shutdown(
                wait=not timed_out, cancel_futures=True)

        decode_executor = self._decode_executor
        self._decode_executor = None
        if decode_executor is not None:
            decode_executor.shutdown(
                wait=not self._decode_busy, cancel_futures=True)

    async def _share_loop(
        self, monitor_index: int, gen: int, first_jpeg: bytes
    ) -> None:
        """Repeatedly capture, adapt quality, throttle unchanged frames, and send.

        Pull-based with no frame queue: if capture or sending runs late, the
        next tick jumps forward to now so stale images never pile up.

        Args:
            monitor_index: 1-based monitor index being shared.
            gen: Generation number guarding against stale loops.
            first_jpeg: Already-captured test frame from start().
        """
        frame_interval = 1.0 / SCREEN_FPS
        spread = frame_interval * SCREEN_PACING_RATIO
        next_tick = time.monotonic()
        pending_jpeg: bytes | None = first_jpeg

        while self._state == _ShareState.SHARING and self._share_generation == gen:
            if pending_jpeg is not None:
                jpeg = pending_jpeg
                pending_jpeg = None
            else:
                capture_task = asyncio.create_task(
                    self._capture_and_encode(monitor_index, self._quality))
                self._capture_task = capture_task
                try:
                    jpeg = await capture_task
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    await self._handle_runtime_capture_error(gen, error)
                    return
                finally:
                    if self._capture_task is capture_task:
                        self._capture_task = None

            if self._state != _ShareState.SHARING or self._share_generation != gen:
                return

            self._adjust_quality(len(jpeg))

            now = time.monotonic()
            should_send = (
                len(jpeg) <= MAX_MESSAGE_SIZE
                and (
                    jpeg != self._last_sent_jpeg
                    or (now - self._last_sent_at) >= SCREEN_UNCHANGED_INTERVAL
                )
            )
            if should_send and self._peers:
                self._last_sent_jpeg = jpeg
                self._last_sent_at = now
                await self._router.send_fragmented(
                    list(self._peers),
                    PacketType.SCREEN,
                    jpeg,
                    spread_seconds=spread,
                )

            next_tick += frame_interval
            now = time.monotonic()
            if next_tick < now:
                # Skip missed slots instead of sending bursts to catch up.
                next_tick = now
            else:
                await asyncio.sleep(next_tick - now)

    async def _handle_runtime_capture_error(
        self, gen: int, error: Exception
    ) -> None:
        """Stop sharing normally and inform the user after a capture error (E2).

        Args:
            gen: Generation of the failing share loop.
            error: The exception raised by the capturer.
        """
        if self._share_generation != gen or self._state != _ShareState.SHARING:
            return
        self._share_generation += 1
        self._state = _ShareState.IDLE
        self._share_task = None
        self._last_sent_jpeg = None
        await self._media_state.set_screen(False)
        self._notify_sharer_if_changed()
        if self.on_error:
            self.on_error(f"Screen sharing stopped: {error}")

    def _adjust_quality(self, jpeg_size: int) -> None:
        """Lower JPEG quality above SCREEN_TARGET_BYTES and recover slowly below.

        Args:
            jpeg_size: Encoded length in bytes of the latest frame.
        """
        if jpeg_size > SCREEN_TARGET_BYTES:
            self._quality = max(
                SCREEN_JPEG_MIN_QUALITY,
                self._quality - SCREEN_QUALITY_STEP_DOWN,
            )
        elif jpeg_size < SCREEN_TARGET_BYTES * SCREEN_QUALITY_RECOVER_RATIO:
            self._quality = min(
                SCREEN_JPEG_QUALITY,
                self._quality + SCREEN_QUALITY_STEP_UP,
            )

    def _handle_media_state_change(self, peer_id: int, bits: int) -> None:
        """Apply lowest-sender_id tie-break (E5) and update current sharer.

        Args:
            peer_id: Remote peer whose MEDIA_STATE changed.
            bits: New 1-byte bitmask for that peer.
        """
        local_id = self._router.local_id
        if (
            self._state in (_ShareState.STARTING, _ShareState.SHARING)
            and (bits & BIT_SCREEN)
            and local_id
            and peer_id < local_id
        ):
            gen = self._share_generation
            task = asyncio.create_task(self._stop_for_conflict(peer_id, gen))
            self._conflict_tasks.add(task)
            task.add_done_callback(self._conflict_tasks.discard)
        self._notify_sharer_if_changed()

    async def _stop_for_conflict(self, winner_id: int, gen: int) -> None:
        """Yield sharing to a peer with a lower sender_id (UC7 E5).

        Args:
            winner_id: sender_id of the peer that continues sharing.
            gen: Share generation active when the conflict was detected.
        """
        if self._share_generation != gen or self._state == _ShareState.IDLE:
            return
        await self.stop()
        if self.on_conflict:
            self.on_conflict(winner_id)

    def _handle_screen_message(self, peer_id: int, data: bytes) -> None:
        """Accept a complete SCREEN JPEG only from the current sharer (BR4).

        If decoding is still busy, the new image overwrites the single pending
        slot so no queue ever builds up.

        Args:
            peer_id: sender_id that sent all fragments.
            data: Reassembled bytes (untrusted until decoded).
        """
        if peer_id == self._router.local_id:
            return
        if self.current_sharer != peer_id:
            return
        self._pending_frame = (peer_id, data)
        if self._decode_task is None or self._decode_task.done():
            self._decode_task = asyncio.create_task(self._decode_loop())

    async def _decode_loop(self) -> None:
        """Decode pending SCREEN images one at a time on the decode thread."""
        loop = asyncio.get_running_loop()
        while self._pending_frame is not None:
            sender_id, data = self._pending_frame
            self._pending_frame = None
            executor = self._get_decode_executor()
            frame = await loop.run_in_executor(
                executor, self._decode_sync, data)
            if frame is None:
                continue
            # Recheck after awaiting the worker thread in case the sharer
            # changed or stopped while decoding was running.
            if self.current_sharer != sender_id:
                continue
            if self.on_frame:
                self.on_frame(sender_id, frame)
        self._decode_task = None

    async def _capture_and_encode(
        self, monitor_index: int, quality: int, reject_black: bool = False
    ) -> bytes:
        """Run one capture + resize + JPEG encode cycle on the capture thread.

        Args:
            monitor_index: 1-based monitor index.
            quality: Target JPEG quality for this frame.
            reject_black: If True, fail when the captured image is all black.

        Returns:
            Encoded JPEG bytes.
        """
        loop = asyncio.get_running_loop()
        executor = self._get_capture_executor()
        return await loop.run_in_executor(
            executor,
            self._capture_and_encode_sync,
            monitor_index,
            quality,
            reject_black,
        )

    def _list_monitors_sync(self) -> list[MonitorInfo]:
        """Worker-thread call to enumerate monitors."""
        return self._capturer.list_monitors()

    def _capture_and_encode_sync(
        self, monitor_index: int, quality: int, reject_black: bool = False
    ) -> bytes:
        """Worker-thread capture, optional Wayland check, and JPEG encoding."""
        image = self._capturer.grab(monitor_index)
        rgb = image.convert("RGB")
        # Wayland isolates apps for security, so X11/XWayland screen grabs used
        # by mss return an all-black image instead of raising an error.
        if reject_black and _is_all_black(rgb):
            raise ScreenCaptureError(WAYLAND_BLACK_ERROR)
        return scale_and_encode(rgb, quality)

    def _decode_sync(self, data: bytes) -> ScreenFrame | None:
        """Worker-thread JPEG validation and decoding."""
        self._decode_busy = True
        try:
            return decode_jpeg(data)
        finally:
            self._decode_busy = False

    def _get_capture_executor(self) -> ThreadPoolExecutor:
        """Lazily create the single-worker capture executor."""
        if self._capture_executor is None:
            self._capture_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="screen-capture")
        return self._capture_executor

    def _get_decode_executor(self) -> ThreadPoolExecutor:
        """Lazily create the single-worker decode executor."""
        if self._decode_executor is None:
            self._decode_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="screen-decode")
        return self._decode_executor

    def _other_sharer(self) -> int | None:
        """Return the lowest remote sender_id currently sharing, or None."""
        remote = [
            peer_id for peer_id in self._media_state.peers_with(BIT_SCREEN)
            if peer_id != self._router.local_id
        ]
        return min(remote) if remote else None

    def _notify_sharer_if_changed(self) -> None:
        """Invoke on_sharer_change when current_sharer changes."""
        sharer = self.current_sharer
        if sharer == self._last_sharer:
            return
        self._last_sharer = sharer
        if self._pending_frame and self._pending_frame[0] != sharer:
            self._pending_frame = None
        if self.on_sharer_change:
            self.on_sharer_change(sharer)
