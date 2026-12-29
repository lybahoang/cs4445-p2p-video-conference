"""Tests for ScreenService (and later RoomController UC7 integration)."""
import asyncio
import io
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from PIL import Image

from app.config import (SCREEN_JPEG_MIN_QUALITY, SCREEN_JPEG_QUALITY,
                        SCREEN_MAX_DECODE_HEIGHT, SCREEN_MAX_DECODE_WIDTH,
                        SCREEN_MAX_WIDTH, SCREEN_TARGET_BYTES)
from app.models import Member, MonitorInfo, PeerState, PeerStatus, Room, SignalDescription
from app.protocol import packet_router
from app.protocol.fragments import MAX_MESSAGE_SIZE, split_into_packets
from app.protocol.packet import Packet, PacketType
from app.protocol.packet_router import PacketRouter
from app.room import room_controller
from app.room.room_controller import RoomController
from app.services import media_state_service, presence_service, screen_service
from app.services.media_state_service import (BIT_CAMERA, BIT_MICROPHONE,
                                              BIT_SCREEN, MediaStateService)
from app.services.screen_service import (AlreadySharingError,
                                         MssScreenCapturer, ScreenCaptureError,
                                         ScreenService, WAYLAND_BLACK_ERROR,
                                         _ShareState, decode_jpeg,
                                         scale_and_encode)


class FakeCapturer:
    """Thread-safe fake capturer returning a deterministic RGB image."""

    def __init__(self, image: Image.Image | None = None) -> None:
        self.monitors = [MonitorInfo(1, 1600, 900)]
        self.image = image if image is not None else Image.new(
            "RGB", (1600, 900), (40, 120, 200))
        self.grab_error: Exception | None = None
        self.grab_calls = 0
        self.closed = False
        self.started_event = threading.Event()
        self.release_event = threading.Event()
        self.release_event.set()
        self.thread_ids: list[int] = []

    def list_monitors(self) -> list[MonitorInfo]:
        self.thread_ids.append(threading.get_ident())
        return list(self.monitors)

    def grab(self, monitor_index: int) -> Image.Image:
        self.thread_ids.append(threading.get_ident())
        self.grab_calls += 1
        self.started_event.set()
        self.release_event.wait(timeout=5)
        if self.grab_error is not None:
            raise self.grab_error
        return self.image

    def close(self) -> None:
        self.thread_ids.append(threading.get_ident())
        self.closed = True


@pytest.fixture(autouse=True)
def fast_screen_timings(monkeypatch):
    """Shorten loop intervals so tests complete rapidly."""
    monkeypatch.setattr(media_state_service, "MEDIA_STATE_INTERVAL", 0.05)
    monkeypatch.setattr(screen_service, "SCREEN_FPS", 20)
    monkeypatch.setattr(screen_service, "SCREEN_UNCHANGED_INTERVAL", 0.12)
    monkeypatch.setattr(packet_router, "SCREEN_PACING_STEP", 0.01)


def make_stack(local_id: int = 2, capturer: FakeCapturer | None = None):
    """Return (screen, media_state, router, capturer, sent_log)."""
    sent: list[tuple[int, Packet]] = []
    pm = AsyncMock()
    pm.send.side_effect = lambda pid, data: sent.append(
        (pid, Packet.decode(data)))
    router = PacketRouter(pm)
    router.local_id = local_id
    media_state = MediaStateService(router)
    fake = capturer if capturer is not None else FakeCapturer()
    screen = ScreenService(router, media_state, capturer=fake)
    return screen, media_state, router, fake, sent


def send_remote_state(
    router: PacketRouter, peer_id: int, seq: int, bits: int
) -> None:
    """Deliver a MEDIA_STATE packet from `peer_id` into `router`."""
    router.handle_data(
        peer_id,
        Packet(PacketType.MEDIA_STATE, peer_id, seq, 0, bytes([bits])).encode(),
    )


def send_remote_screen(
    router: PacketRouter, peer_id: int, seq: int, data: bytes
) -> None:
    """Deliver all fragments of a SCREEN message from `peer_id`."""
    for pkt in split_into_packets(PacketType.SCREEN, peer_id, seq, 0, data):
        router.handle_data(peer_id, pkt.encode())


def make_jpeg(width: int = 64, height: int = 48, color=(10, 200, 30)) -> bytes:
    """Create valid JPEG bytes for receiver tests."""
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="JPEG", quality=50)
    return buf.getvalue()


def test_mss_capturer_excludes_monitors_zero(monkeypatch):
    """monitors[0] (combined virtual desktop) must never be offered."""
    fake_sct = SimpleNamespace(
        monitors=[
            {"left": 0, "top": 0, "width": 3840, "height": 1080},
            {"left": 0, "top": 0, "width": 1920, "height": 1080},
            {"left": 1920, "top": 0, "width": 1920, "height": 1080},
        ],
        close=Mock(),
    )
    fake_mss_module = SimpleNamespace(mss=lambda: fake_sct)
    monkeypatch.setitem(__import__("sys").modules, "mss", fake_mss_module)

    capturer = MssScreenCapturer()
    monitors = capturer.list_monitors()
    assert monitors == [
        MonitorInfo(index=1, width=1920, height=1080, left=0, top=0),
        MonitorInfo(index=2, width=1920, height=1080, left=1920, top=0),
    ]
    capturer.close()
    fake_sct.close.assert_called_once()


def test_scale_and_encode_downscales_only_and_never_enlarges():
    """Images wider than 1280 are scaled down; narrower ones stay untouched."""
    wide = Image.new("RGB", (2560, 1440), (100, 100, 100))
    wide_frame = decode_jpeg(scale_and_encode(wide, SCREEN_JPEG_QUALITY))
    assert wide_frame is not None
    assert wide_frame.width == SCREEN_MAX_WIDTH
    assert wide_frame.height == 720

    small = Image.new("RGB", (640, 480), (100, 100, 100))
    small_frame = decode_jpeg(scale_and_encode(small, SCREEN_JPEG_QUALITY))
    assert small_frame is not None
    assert (small_frame.width, small_frame.height) == (640, 480)


def test_decode_jpeg_rejects_broken_and_oversized_images():
    """Untrusted broken bytes, PNG data, and absurd dimensions return None."""
    assert decode_jpeg(b"") is None
    assert decode_jpeg(b"not a jpeg at all") is None

    png_buf = io.BytesIO()
    Image.new("RGB", (16, 16)).save(png_buf, format="PNG")
    assert decode_jpeg(png_buf.getvalue()) is None

    # Oversized dimensions check (mocked Image.open header without allocating).
    oversized = make_jpeg(16, 16)
    with pytest.MonkeyPatch.context() as mp:
        class FakeImage:
            format = "JPEG"
            size = (SCREEN_MAX_DECODE_WIDTH + 1, SCREEN_MAX_DECODE_HEIGHT)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        mp.setattr(Image, "open", lambda *args, **kwargs: FakeImage())
        assert decode_jpeg(oversized) is None


def test_start_stop_and_stop_twice():
    """start() sends screen=1 and SCREEN packets; stop() twice is safe."""
    async def scenario():
        screen, media_state, _, capturer, sent = make_stack(local_id=1)
        screen.add_peer(2)
        media_state.add_peer(2)
        await asyncio.sleep(0)
        sent.clear()

        assert await screen.start(1) is True
        assert screen.is_sharing is True
        assert screen.current_sharer == 1
        assert await screen.start(1) is True  # idempotent
        await asyncio.sleep(0.06)

        assert any(
            p.type == PacketType.MEDIA_STATE and p.payload == bytes([BIT_SCREEN])
            for _, p in sent
        )
        assert any(p.type == PacketType.SCREEN for _, p in sent)

        await screen.stop()
        await screen.stop()  # safe twice
        assert screen.is_sharing is False
        assert screen.current_sharer is None
        assert media_state.is_screen_on is False
        assert sent[-1][1].type == PacketType.MEDIA_STATE
        assert sent[-1][1].payload == bytes([0])
        assert capturer.thread_ids
        assert len(set(capturer.thread_ids)) == 1
        assert capturer.thread_ids[0] != threading.get_ident()
        await screen.close()
        assert capturer.closed is True

    asyncio.run(scenario())


def test_e1_capture_failure_at_start_sends_nothing():
    """E1: failing the test capture raises and sends no MEDIA_STATE or SCREEN."""
    async def scenario():
        capturer = FakeCapturer()
        capturer.grab_error = RuntimeError("permission denied")
        screen, media_state, _, _, sent = make_stack(
            local_id=1, capturer=capturer)
        screen.add_peer(2)
        media_state.add_peer(2)
        await asyncio.sleep(0)
        sent.clear()

        with pytest.raises(ScreenCaptureError):
            await screen.start(1)
        assert screen.is_sharing is False
        assert media_state.is_screen_on is False
        assert sent == []
        await screen.close()

    asyncio.run(scenario())


def test_e2_capture_failure_during_sharing_stops_and_notifies():
    """E2: monitor disappearing mid-share tells the user and sends screen=0."""
    async def scenario():
        capturer = FakeCapturer()
        screen, media_state, _, _, sent = make_stack(
            local_id=1, capturer=capturer)
        on_error = Mock()
        screen.on_error = on_error
        screen.add_peer(2)
        media_state.add_peer(2)

        assert await screen.start(1) is True
        capturer.grab_error = RuntimeError("monitor unplugged")
        await asyncio.sleep(0.1)

        assert screen.is_sharing is False
        assert media_state.is_screen_on is False
        on_error.assert_called_once()
        assert any(
            p.type == PacketType.MEDIA_STATE and p.payload == bytes([0])
            for _, p in sent
        )
        await screen.close()

    asyncio.run(scenario())


def test_stop_while_start_waits_for_test_capture_never_starts_sharing():
    """Addition 3: stop() cancels a slow/stuck test capture and sends nothing."""
    async def scenario():
        capturer = FakeCapturer()
        capturer.release_event.clear()
        screen, media_state, _, _, sent = make_stack(
            local_id=1, capturer=capturer)
        screen.add_peer(2)
        media_state.add_peer(2)
        await asyncio.sleep(0)
        sent.clear()

        start_task = asyncio.create_task(screen.start(1))
        await asyncio.sleep(0.03)
        assert capturer.started_event.is_set()

        t0 = time.monotonic()
        await screen.stop()
        elapsed = time.monotonic() - t0
        assert elapsed < 0.5  # must not wait for the blocked capture thread

        capturer.release_event.set()
        result = await start_task
        assert result is False
        assert screen.is_sharing is False
        assert media_state.is_screen_on is False
        assert sent == []
        await screen.close()

    asyncio.run(scenario())


def test_a2_already_sharing_and_e5_simultaneous_start_tie_break():
    """A2 blocks start; E5 keeps lower sender_id and stops the higher one."""
    async def scenario():
        # A2: peer 1 is already sharing, so peer 2 cannot start.
        screen, _, router, _, _ = make_stack(local_id=2)
        send_remote_state(router, 1, 0, BIT_SCREEN)
        assert screen.current_sharer == 1
        with pytest.raises(AlreadySharingError) as exc:
            await screen.start(1)
        assert exc.value.sharer_id == 1

        # Clear peer 1; peer 2 starts, then peer 3 starts too -> peer 2 wins.
        send_remote_state(router, 1, 1, 0)
        conflict = Mock()
        screen.on_conflict = conflict
        assert await screen.start(1) is True
        send_remote_state(router, 3, 0, BIT_SCREEN)
        await asyncio.sleep(0.03)
        assert screen.is_sharing is True
        assert screen.current_sharer == 2
        conflict.assert_not_called()

        # Peer 1 starts at the same time -> lower sender_id (1) wins.
        send_remote_state(router, 1, 2, BIT_SCREEN)
        await asyncio.sleep(0.03)
        assert screen.is_sharing is False
        assert screen.current_sharer == 1
        conflict.assert_called_once_with(1)
        await screen.close()

    asyncio.run(scenario())


def test_br4_ignores_non_sharer_screen_packets_and_picks_lowest_sender_id():
    """Only SCREEN images from the lowest sender_id with screen=1 are decoded."""
    async def scenario():
        screen, _, router, _, _ = make_stack(local_id=4)
        frames = []
        screen.on_frame = lambda sid, frame: frames.append((sid, frame))

        img_non_sharer = make_jpeg(32, 24, (255, 0, 0))
        img_peer3 = make_jpeg(48, 24, (0, 255, 0))
        img_peer1 = make_jpeg(64, 24, (0, 0, 255))

        # Nobody has screen=1 yet.
        send_remote_screen(router, 3, 0, img_non_sharer)
        await asyncio.sleep(0.03)
        assert frames == []

        # Both peer 3 and peer 1 have screen=1 -> peer 1 is the active sharer.
        send_remote_state(router, 3, 0, BIT_SCREEN)
        send_remote_state(router, 1, 0, BIT_SCREEN)
        assert screen.current_sharer == 1

        send_remote_screen(router, 3, 1, img_peer3)
        await asyncio.sleep(0.03)
        assert frames == []

        send_remote_screen(router, 1, 0, img_peer1)
        await asyncio.sleep(0.05)
        assert len(frames) == 1
        assert frames[0][0] == 1
        assert (frames[0][1].width, frames[0][1].height) == (64, 24)
        await screen.close()

    asyncio.run(scenario())


def test_quality_adapts_and_unchanged_frame_is_throttled():
    """Large images lower quality, small ones recover, unchanged waits 1 s."""
    async def scenario():
        screen, media_state, _, _, sent = make_stack(local_id=1)
        screen._adjust_quality(SCREEN_TARGET_BYTES + 1)
        assert screen._quality < SCREEN_JPEG_QUALITY
        dropped = screen._quality
        screen._adjust_quality(1000)
        assert dropped < screen._quality <= SCREEN_JPEG_QUALITY
        # Over-limit frame is never sent.
        screen._quality = SCREEN_JPEG_MIN_QUALITY
        assert len(scale_and_encode(Image.new("RGB", (64, 64)), 50)) <= MAX_MESSAGE_SIZE

        screen._quality = SCREEN_JPEG_QUALITY
        screen.add_peer(2)
        media_state.add_peer(2)
        assert await screen.start(1) is True
        await asyncio.sleep(0.08)
        initial_seqs = {
            p.seq for _, p in sent if p.type == PacketType.SCREEN
        }
        assert len(initial_seqs) == 1

        # Wait past SCREEN_UNCHANGED_INTERVAL (0.12 s): refreshed once.
        await asyncio.sleep(0.1)
        later_seqs = {
            p.seq for _, p in sent if p.type == PacketType.SCREEN
        }
        assert len(later_seqs) >= 2
        await screen.close()

    asyncio.run(scenario())


# --- RoomController UC7 integration tests ---

ROOM_ID = "0123456789abcdef" * 2
AN, BINH, CHI = Member(1, "An"), Member(2, "Binh"), Member(3, "Chi")


def make_room_controller(capturer: FakeCapturer | None = None):
    """Build a RoomController with fake signaling, fake peers, and packet log."""
    log: list[tuple[int, Packet] | str] = []
    signaling, peers = AsyncMock(), AsyncMock()
    signaling.generate_room_id = Mock(side_effect=[ROOM_ID, "f" * 32])
    signaling.join_room.return_value = (Room(ROOM_ID, "Team"), CHI, [AN, BINH])
    signaling.remove_leftover_member.return_value = True
    peers.connect_as_joiner.side_effect = (
        lambda room, my_id, member, client: PeerState(
            member, PeerStatus.CONNECTED))
    peers.accept_offer.side_effect = (
        lambda room, my_id, sid, offer, client: PeerState(
            Member(sid, f"Peer {sid}"), PeerStatus.CONNECTED))
    peers.send.side_effect = (
        lambda pid, data: log.append((pid, Packet.decode(data))))
    peers.close_all.side_effect = lambda: log.append("close_all")

    controller = RoomController(signaling, peers)
    fake_cap = capturer if capturer is not None else FakeCapturer()
    controller.screen._capturer = fake_cap
    return controller, signaling, peers, fake_cap, log


def test_leaving_while_sharing_stops_capture_resets_bits_before_leave(monkeypatch):
    """A4 + Addition 2: stop capture, reset all 3 bits, nothing sent after LEAVE."""
    monkeypatch.setattr(presence_service, "PING_INTERVAL", 0.5)
    monkeypatch.setattr(presence_service, "LEAVE_REPEAT_INTERVAL", 0.001)
    monkeypatch.setattr(room_controller, "LEFTOVER_DELAY", 0.2)

    async def scenario():
        controller, _, _, fake_cap, log = make_room_controller()
        await controller.join_room(ROOM_ID, "Chi", Mock(), Mock())
        controller._media_state._local_bits = BIT_MICROPHONE | BIT_CAMERA
        assert await controller.screen.start(1) is True
        await asyncio.sleep(0.05)

        await controller.leave_room()
        assert controller.screen.is_sharing is False
        assert controller._media_state.local_bits == 0

        packet_entries = [e for e in log if isinstance(e, tuple)]
        first_leave_idx = next(
            i for i, (_, p) in enumerate(packet_entries)
            if p.type == PacketType.LEAVE
        )
        before_leave = packet_entries[:first_leave_idx]
        after_leave = packet_entries[first_leave_idx:]

        assert any(
            p.type == PacketType.MEDIA_STATE and not (p.payload[0] & BIT_SCREEN)
            for _, p in before_leave
        )
        assert not any(
            p.type in (PacketType.SCREEN, PacketType.MEDIA_STATE)
            for _, p in after_leave
        )

        # No stray periodic MEDIA_STATE or SCREEN arrives after leaving.
        log.clear()
        await asyncio.sleep(0.12)
        assert not any(
            isinstance(e, tuple)
            and e[1].type in (PacketType.SCREEN, PacketType.MEDIA_STATE)
            for e in log
        )

        # Entering another room starts with a clean state.
        await controller.create_room("Next", "Chi", Mock(), Mock())
        assert controller.screen.is_sharing is False
        assert controller.screen.current_sharer is None
        assert controller._media_state.local_bits == 0
        await controller.leave_room()
        await controller.close()
        assert fake_cap.closed is True

    asyncio.run(scenario())


def test_leaving_while_start_capture_is_stuck_still_leaves(monkeypatch):
    """Addition 3: a stuck test capture must not prevent leaving the meeting."""
    monkeypatch.setattr(presence_service, "PING_INTERVAL", 0.5)
    monkeypatch.setattr(presence_service, "LEAVE_REPEAT_INTERVAL", 0.001)

    async def scenario():
        capturer = FakeCapturer()
        capturer.release_event.clear()
        controller, _, _, _, log = make_room_controller(capturer)
        await controller.join_room(ROOM_ID, "Chi", Mock(), Mock())

        start_task = asyncio.create_task(controller.screen.start(1))
        await asyncio.sleep(0.03)
        assert capturer.started_event.is_set()

        t0 = time.monotonic()
        await controller.leave_room()
        assert time.monotonic() - t0 < 0.5
        assert controller.room is None

        capturer.release_event.set()
        assert await start_task is False
        assert controller.screen.is_sharing is False
        assert not any(
            isinstance(e, tuple) and e[1].type == PacketType.SCREEN
            for e in log
        )
        await controller.close()

    asyncio.run(scenario())


def test_sharer_leaving_or_timing_out_clears_viewer_screen(monkeypatch):
    """E6: LEAVE and 6s timeout both clear the viewer's active sharer."""
    monkeypatch.setattr(presence_service, "PING_INTERVAL", 0.02)
    monkeypatch.setattr(presence_service, "PEER_TIMEOUT", 0.1)
    monkeypatch.setattr(presence_service, "LEAVE_REPEAT_INTERVAL", 0.001)
    monkeypatch.setattr(room_controller, "LEFTOVER_DELAY", 0.5)

    async def scenario():
        controller, _, peers, _, _ = make_room_controller()
        sharer_events: list[int | None] = []
        controller.screen.on_sharer_change = sharer_events.append
        await controller.join_room(ROOM_ID, "Chi", Mock(), Mock())

        # Peer 1 shares, then sends LEAVE.
        send_remote_state(controller._router, 1, 0, BIT_SCREEN)
        assert controller.screen.current_sharer == 1
        peers.on_data(1, Packet(PacketType.LEAVE, 1, 0, 0).encode())
        await asyncio.sleep(0.02)
        assert controller.screen.current_sharer is None
        assert sharer_events[-1] is None

        # Peer 2 shares, then goes silent until timeout.
        send_remote_state(controller._router, 2, 0, BIT_SCREEN)
        assert controller.screen.current_sharer == 2
        await asyncio.sleep(0.18)
        assert controller.screen.current_sharer is None
        await controller.leave_room()
        await controller.close()

    asyncio.run(scenario())


def test_sharing_alone_reaches_late_joiner(monkeypatch):
    """A3: creator can share alone and a newly connected peer gets state+frame."""
    monkeypatch.setattr(presence_service, "PING_INTERVAL", 0.5)
    monkeypatch.setattr(presence_service, "LEAVE_REPEAT_INTERVAL", 0.001)

    async def scenario():
        controller, signaling, _, _, log = make_room_controller()
        await controller.create_room("Solo", "An", Mock(), Mock())
        assert await controller.screen.start(1) is True
        assert controller.screen.current_sharer == 1

        # Binh joins later.
        offer_cb = signaling.subscribe_offers.await_args.args[2]
        offer_cb(2, SignalDescription("u2", "p2"))
        await asyncio.sleep(0.12)

        assert any(
            isinstance(e, tuple) and e[0] == 2
            and e[1].type == PacketType.MEDIA_STATE
            and e[1].payload == bytes([BIT_SCREEN])
            for e in log
        )
        assert any(
            isinstance(e, tuple) and e[0] == 2
            and e[1].type == PacketType.SCREEN
            for e in log
        )
        await controller.leave_room()
        await controller.close()

    asyncio.run(scenario())


def test_reused_sender_id_clears_on_offer_and_preserves_early_packets(monkeypatch):
    """Addition 1: clear old state on incoming offer, not after ICE connects."""
    monkeypatch.setattr(presence_service, "PING_INTERVAL", 0.5)
    monkeypatch.setattr(presence_service, "LEAVE_REPEAT_INTERVAL", 0.001)

    async def scenario():
        controller, signaling, peers, _, _ = make_room_controller()
        offer_entered = asyncio.Event()
        release_offer = asyncio.Event()

        async def delayed_accept(room, my_id, sid, offer, client):
            offer_entered.set()
            await release_offer.wait()
            return PeerState(Member(sid, f"Peer {sid}"), PeerStatus.CONNECTED)

        peers.accept_offer.side_effect = delayed_accept
        await controller.create_room("Team", "An", Mock(), Mock())

        # Old peer 2 sent MEDIA_STATE seq=40 and a partial SCREEN fragment seq=40.
        send_remote_state(controller._router, 2, 40, BIT_SCREEN)
        old_frag = split_into_packets(
            PacketType.SCREEN, 2, 40, 0, b"x" * 2000)[0]
        peers.on_data(2, old_frag.encode())
        assert controller._media_state.remote_bits(2) == BIT_SCREEN

        # New peer reuses sender_id 2: offer arrives.
        offer_cb = signaling.subscribe_offers.await_args.args[2]
        offer_cb(2, SignalDescription("u-new", "p-new"))
        await offer_entered.wait()

        # Old state was cleared BEFORE accept_offer finished.
        assert controller._media_state.remote_bits(2) == 0

        # New peer sends MEDIA_STATE seq=0 BEFORE accept_offer returns.
        send_remote_state(controller._router, 2, 0, BIT_SCREEN)
        assert controller._media_state.remote_bits(2) == BIT_SCREEN

        release_offer.set()
        await asyncio.sleep(0.03)
        # Completing ICE (watch/add_peer) must NOT wipe the early packet!
        assert controller._media_state.remote_bits(2) == BIT_SCREEN

        # New peer's SCREEN seq=0 must also be accepted.
        received: list[bytes] = []
        controller._router.register_message(
            PacketType.SCREEN, lambda sid, data: received.append(data))
        new_frag = split_into_packets(PacketType.SCREEN, 2, 0, 0, b"fresh")[0]
        peers.on_data(2, new_frag.encode())
        assert received == [b"fresh"]

        await controller.leave_room()
        await controller.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("env_var, value", [
    ("XDG_SESSION_TYPE", "wayland"),
    ("WAYLAND_DISPLAY", "wayland-0"),
])
def test_wayland_black_capture_is_refused_and_sends_nothing(
    monkeypatch, env_var, value
):
    """Wayland + all-black frame fails as E1 on the worker thread."""
    monkeypatch.delenv("XDG_SESSION_TYPE", raising=False)
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
    monkeypatch.setenv(env_var, value)

    async def scenario():
        black = Image.new("RGB", (640, 480), (0, 0, 0))
        capturer = FakeCapturer(image=black)
        screen, media_state, _, _, sent = make_stack(
            local_id=1, capturer=capturer)
        screen.add_peer(2)
        media_state.add_peer(2)
        await asyncio.sleep(0)
        sent.clear()

        with pytest.raises(ScreenCaptureError) as exc:
            await screen.start(1)
        assert str(exc.value) == WAYLAND_BLACK_ERROR
        assert screen.is_sharing is False
        assert screen._state == _ShareState.IDLE
        assert media_state.is_screen_on is False
        assert sent == []
        assert capturer.thread_ids[0] != threading.get_ident()
        await screen.close()

    asyncio.run(scenario())


def test_non_wayland_black_capture_is_allowed(monkeypatch):
    """Outside Wayland, a genuinely black monitor may still be shared."""
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
    monkeypatch.setenv("XDG_SESSION_TYPE", "x11")

    async def scenario():
        black = Image.new("RGB", (640, 480), (0, 0, 0))
        capturer = FakeCapturer(image=black)
        screen, media_state, _, _, sent = make_stack(
            local_id=1, capturer=capturer)
        screen.add_peer(2)
        media_state.add_peer(2)
        await asyncio.sleep(0)
        sent.clear()

        assert await screen.start(1) is True
        await asyncio.sleep(0.05)
        assert screen.is_sharing is True
        assert media_state.is_screen_on is True
        assert any(
            p.type == PacketType.MEDIA_STATE and p.payload == bytes([BIT_SCREEN])
            for _, p in sent
        )
        assert any(p.type == PacketType.SCREEN for _, p in sent)
        await screen.close()

    asyncio.run(scenario())
