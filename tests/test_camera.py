"""Tests for camera video. No Internet and no real camera is needed."""
import asyncio
import random
import threading
import time
from unittest.mock import AsyncMock, Mock

import numpy as np
import pytest

from app.config import CAMERA_FPS, CAMERA_HEIGHT, CAMERA_WIDTH
from app.models import Member, PeerState, PeerStatus, Room
from app.protocol.fragmentation import MAX_DATA_SIZE, Reassembler, split
from app.protocol.packet import Packet, PacketType, is_newer
from app.protocol.packet_router import PacketRouter
from app.room.room_controller import RoomController
from app.services.camera_service import CameraError, CameraService
from app.services.media_state_service import Media, MediaStateService


class FakeCamera:
    """Behaves like cv2.VideoCapture for a 1280x720 camera at 100 fps."""

    def __init__(self, images: int = 10**6, failing=()) -> None:
        """Deliver `images` pictures, then fail like an unplugged camera.

        Args:
            images: Number of pictures.
            failing: Numbers of single reads that fail (1 = the first).
        """
        self.left, self.failing, self.reads = images, failing, 0
        self.released = False

    def grab(self) -> bool:
        """Wait for the next picture."""
        time.sleep(0.01)
        self.left -= 1
        self.reads += 1
        return self.left >= 0 and self.reads not in self.failing

    def retrieve(self):
        """Return a picture with a smooth pattern."""
        row = np.linspace(0, 255, 1280, dtype=np.uint8)
        return True, np.repeat(np.tile(row, (720, 1))[..., None], 3, axis=2)

    def release(self) -> None:
        """Remember that the camera is free again."""
        self.released = True


class Peer:
    """All camera objects of one participant; `sent` holds (to, packet)."""

    def __init__(self, my_id: int, others: list[int]) -> None:
        """Connect real services to a fake PeerManager."""
        self.my_id, self.sent = my_id, []
        manager = AsyncMock()
        manager.send.side_effect = lambda to, data: self.sent.append(
            (to, Packet.decode(data)))
        self.router = PacketRouter(manager)
        self.router.local_id = my_id
        self.state = MediaStateService(self.router, lambda: others)
        self.camera = CameraService(self.router, self.state, lambda: others)
        self.camera.on_frame, self.camera.on_error = Mock(), Mock()
        self.camera.enter_room()

    def use(self, camera) -> None:
        """Choose the camera, or an exception that opening it raises."""
        self.camera._open_camera = Mock(side_effect=[camera] * 9)

    def packets(self, to: int, kind: PacketType) -> list[Packet]:
        """Return the packets of one type sent to one peer."""
        return [p for receiver, p in self.sent
                if receiver == to and p.type == kind]


def fragments(seq: int, data: bytes, timestamp: int = 0) -> list[Packet]:
    """Build the VIDEO packets for some data from peer 1."""
    pieces = split(data)
    return [Packet(PacketType.VIDEO, 1, seq, timestamp, piece, i, len(pieces))
            for i, piece in enumerate(pieces)]


def test_is_newer_handles_wrap_around():
    """seq 65535 is followed by 0."""
    assert is_newer(0, 65535, 16) and not is_newer(65535, 0, 16)
    assert is_newer(8, 7, 16) and not is_newer(7, 7, 16)


def test_fragments_are_reassembled_in_any_order():
    """Order and repeated packets do not matter."""
    data = random.Random(1).randbytes(5000)
    packets = fragments(65535, data)
    assert len(packets) == 5
    reassembler = Reassembler()
    assert all(reassembler.add(p) is None for p in [*packets[:0:-1],
                                                    packets[2]])
    assert reassembler.add(packets[0]) == data


def test_lost_fragment_drops_only_that_image():
    """The next image is shown; the late rest of the old one is ignored."""
    old, new = fragments(65535, b"a" * 3000), fragments(0, b"b" * 3000)
    reassembler = Reassembler()
    for packet in [*old[:2], *new[:2]]:
        assert reassembler.add(packet) is None
    assert reassembler.add(new[2]) == b"b" * 3000
    assert reassembler.add(old[2]) is None
    assert not reassembler._unfinished


def test_unfinished_images_do_not_fill_the_memory():
    """Images that never become complete are given up."""
    reassembler = Reassembler()
    for seq in range(100):
        reassembler.add(fragments(seq, b"a" * 3000)[0])
    assert len(reassembler._unfinished) <= 3


def test_metrics_count_dropped_images_and_ignore_time_with_camera_off(
        tmp_path):
    """The CSV file has the numbers for the report; two runs are added up."""
    peer, path = Peer(2, [1]), tmp_path / "camera.csv"
    jpeg = CameraService._capture(FakeCamera(), 0, threading.Event())[1]

    def receive(seq, lost=False):
        time.sleep(0.02)
        for packet in fragments(seq, jpeg, timestamp=seq + 1)[lost:]:
            peer.router.handle_data(1, packet.encode())

    for seq in (65533, 65534):
        receive(seq)
    receive(65535, lost=True)
    receive(0)  # seq starts again
    peer.router.handle_data(1, Packet(
        PacketType.MEDIA_STATE, 1, 0, 1, b"\x00").encode())
    time.sleep(0.5)  # must not lower the rate
    receive(1)
    receive(2)
    for _ in range(2):
        peer.camera.forget(1)
        peer.camera.export_metrics(path)
        receive(9)
    rows = path.read_text().splitlines()
    assert len(rows) == 3 and rows[0].startswith("timestamp,local_sender_id")
    fields = rows[1].split(",")
    assert fields[1:5] == ["2", "1", "5", "1"]
    assert float(fields[5]) > 20


def test_split_limits():
    """frag_count has 1 byte, so 255 fragments are the maximum."""
    assert len(split(b"x" * MAX_DATA_SIZE)) == 255
    for data in (b"", b"x" * (MAX_DATA_SIZE + 1)):
        with pytest.raises(ValueError):
            split(data)


def test_image_travels_to_every_peer_and_camera_can_be_restarted():
    """On -> images at the configured rate -> off -> on again."""
    async def scenario():
        sender, receiver = Peer(1, [2, 3]), Peer(2, [1])
        for _ in range(2):
            sender.sent.clear()
            device = FakeCamera()
            sender.use(device)
            await sender.camera.start()
            await asyncio.sleep(0.5)
            await sender.camera.stop()
            assert device.released and not sender.camera.is_on
            assert sender.camera.on_frame.call_args.args == (1, None)

            for peer_id in (2, 3):
                video = sender.packets(peer_id, PacketType.VIDEO)
                images = len({p.seq for p in video})
                assert 2 <= images <= 0.5 * CAMERA_FPS + 2
                states = sender.packets(peer_id, PacketType.MEDIA_STATE)
                assert [p.payload for p in states] == [b"\x02", b"\x00"]

            receiver.camera.on_frame.reset_mock()
            for to, packet in sender.sent:
                if to == 2:
                    receiver.router.handle_data(1, packet.encode())
            shown = [c.args for c in receiver.camera.on_frame.call_args_list]
            assert len(shown) == images + 1 and shown[-1] == (1, None)
            assert shown[0][1].width == CAMERA_WIDTH  # 16:9 keeps its shape
            assert shown[0][1].height == 270 <= CAMERA_HEIGHT

    asyncio.run(scenario())


@pytest.mark.parametrize("problem", [CameraError("busy"), RuntimeError("x")])
def test_camera_cannot_be_opened(problem):
    """The user gets an error and can try again."""
    async def scenario():
        peer = Peer(1, [2])
        peer.use(problem)
        with pytest.raises(CameraError):
            await peer.camera.start()
        assert not peer.camera.is_on and not peer.sent

    asyncio.run(scenario())


def test_camera_is_unplugged(monkeypatch):
    """The others are told, and the UI shows an error once."""
    monkeypatch.setattr("app.services.camera_service.CAMERA_RETRY_PAUSE", 0)

    async def scenario():
        peer, device = Peer(1, [2]), FakeCamera(images=5)
        peer.use(device)
        await peer.camera.start()
        await asyncio.sleep(0.3)
        assert device.released and not peer.camera.is_on
        peer.camera.on_error.assert_called_once()
        assert peer.packets(2, PacketType.MEDIA_STATE)[-1].payload == b"\x00"

    asyncio.run(scenario())


def test_stop_while_the_camera_is_still_opening():
    """Leaving during a slow start must not leave the camera on."""
    async def scenario():
        peer, device = Peer(1, [2]), FakeCamera()
        peer.camera._open_camera = lambda: time.sleep(0.1) or device
        starting = asyncio.create_task(peer.camera.start())
        await asyncio.sleep(0.02)
        await peer.camera.stop()
        await starting
        assert device.released and not peer.camera.is_on
        assert not peer.packets(2, PacketType.VIDEO)

    asyncio.run(scenario())


def test_leaving_while_a_broken_camera_is_opening_shows_no_error():
    """The user is on the home page already, so an error would confuse."""
    def open_slowly():
        time.sleep(0.1)
        raise CameraError("busy")

    async def scenario():
        peer = Peer(1, [2])
        peer.camera._open_camera = open_slowly
        starting = asyncio.create_task(peer.camera.start())
        await asyncio.sleep(0.02)
        await peer.camera.leave_room()
        await starting  # must not raise
        peer.camera.on_error.assert_not_called()

    asyncio.run(scenario())


def test_single_failed_reads_are_tolerated():
    """Only many failures in a row switch the camera off."""
    async def scenario():
        peer = Peer(1, [2])
        peer.use(FakeCamera(failing=(1, 2, 3, 8, 12)))
        await peer.camera.start()
        await asyncio.sleep(0.4)
        assert peer.camera.is_on and peer.packets(2, PacketType.VIDEO)
        await peer.camera.stop()
        peer.camera.on_error.assert_not_called()

    asyncio.run(scenario())


def test_unexpected_exception_switches_the_camera_off():
    """The window must not say 'Camera: On' when nothing is sent."""
    async def scenario():
        peer, device = Peer(1, [2]), FakeCamera()
        device.retrieve = Mock(side_effect=RuntimeError("driver"))
        peer.use(device)
        await peer.camera.start()
        await asyncio.sleep(0.2)
        assert device.released and not peer.camera.is_on
        peer.camera.on_error.assert_called_once()

    asyncio.run(scenario())


def test_grab_that_does_not_wait_uses_little_cpu():
    """DirectShow may return at once; we must not call it in a tight loop."""
    device = FakeCamera()
    device.grab = Mock(return_value=True)
    CameraService._capture(device, time.monotonic() + 0.1, threading.Event())
    assert device.grab.call_count <= 25


def make_room_controller():
    """Return a RoomController that is connected to An after joining."""
    signaling, peers = AsyncMock(), AsyncMock()
    signaling.join_room.return_value = (
        Room("ab" * 16, "Team"), Member(2, "Binh"), [Member(1, "An")])
    peers.connect_as_joiner.side_effect = (
        lambda room, my_id, member, client: PeerState(
            member, PeerStatus.CONNECTED))
    controller = RoomController(signaling, peers)
    controller.camera.on_frame = Mock()
    controller.camera._open_camera = FakeCamera
    return controller, signaling, peers


async def join(controller):
    """Enter the room through UC2."""
    await controller.join_room("ab" * 16, "Binh", Mock(), Mock())


def test_camera_cannot_be_switched_on_while_leaving():
    """A click during 'Leaving...' must not leave the camera on."""
    async def scenario():
        controller, signaling, _ = make_room_controller()
        await join(controller)
        await controller.camera.start()
        assert controller.camera.is_on

        async def click(*args):
            await controller.camera.start()
        signaling.remove_member.side_effect = click
        await controller.leave_room()
        assert not controller.camera.is_on
        await controller.camera.start()  # on the home page
        assert not controller.camera.is_on

        await join(controller)
        assert not controller.camera.is_on  # off in the next room
        await controller.camera.start()     # but usable again
        assert controller.camera.is_on
        await controller.leave_room()

    asyncio.run(scenario())


def test_next_room_shows_a_peer_with_a_lower_seq():
    """Another person has sender_id 1 there and counts from 0."""
    jpeg = CameraService._capture(FakeCamera(), 0, threading.Event())[1]

    async def scenario():
        controller, signaling, peers = make_room_controller()

        def receive_image(seq):
            controller.camera.on_frame.reset_mock()
            for packet in fragments(seq, jpeg, timestamp=seq):
                peers.on_data(1, packet.encode())
            return controller.camera.on_frame.called

        await join(controller)
        # This packet arrives while we are leaving.
        peers.close_all.side_effect = lambda: receive_image(5001)
        assert receive_image(5000)
        await controller.leave_room()
        await join(controller)
        assert receive_image(0)
        await controller.leave_room()

    asyncio.run(scenario())


def test_late_image_after_camera_off_is_not_shown():
    """A delayed VIDEO packet must not bring the picture back."""
    peer = Peer(2, [1])
    jpeg = CameraService._capture(FakeCamera(), 0, threading.Event())[1]

    def receive_image(seq, timestamp):
        for packet in fragments(seq, jpeg, timestamp):
            peer.router.handle_data(1, packet.encode())

    receive_image(0, 1000)
    off = Packet(PacketType.MEDIA_STATE, 1, 0, 1100, bytes([Media.MIC]))
    peer.router.handle_data(1, off.encode())
    receive_image(1, 1050)
    assert peer.camera.on_frame.call_args.args == (1, None)
    receive_image(2, 1200)  # switched on again, "on" packet lost
    assert peer.camera.on_frame.call_args.args[1] is not None


def test_invalid_video_data_is_ignored():
    """Anything can arrive over UDP."""
    peer = Peer(2, [1])
    for packet in (*fragments(0, b"not a jpeg"),
                   Packet(PacketType.VIDEO, 1, 1, 0, b"x", 5, 2)):
        peer.router.handle_data(1, packet.encode())
    peer.camera.on_frame.assert_not_called()


def test_state_is_repeated_and_old_states_are_ignored(monkeypatch):
    """A lost MEDIA_STATE packet is corrected by the next one."""
    monkeypatch.setattr(
        "app.services.media_state_service.MEDIA_STATE_INTERVAL", 0.01)

    async def scenario():
        peer = Peer(2, [1])
        peer.state.start()
        await asyncio.sleep(0.05)
        peer.state.stop()
        assert len(peer.packets(1, PacketType.MEDIA_STATE)) >= 3

        listener = Mock()
        peer.state.add_listener(listener)
        for seq, payload in ((5, b"\x02"), (4, b"\x00"), (6, b"")):
            peer.router.handle_data(1, Packet(
                PacketType.MEDIA_STATE, 1, seq, 9, payload).encode())
        listener.assert_called_once_with(1, Media.CAMERA, 9)

    asyncio.run(scenario())
