"""Tests for the packet format and PacketRouter."""
from unittest.mock import AsyncMock, Mock

import pytest

from app.protocol.packet import MAX_PAYLOAD_SIZE, Packet, PacketType
from app.protocol.packet_router import PacketRouter


def test_leave_packet_is_only_the_10_byte_header():
    """The bytes match the table in the project specification."""
    data = Packet(PacketType.LEAVE, sender_id=3, seq=258, timestamp=1).encode()
    assert data == bytes([5, 3, 1, 2, 0, 1, 0, 0, 0, 1])


def test_decode_reverses_encode():
    """The receiver sees exactly what the sender created."""
    packet = Packet(PacketType.VIDEO, 2, 65535, 123456, b"jpeg", 1, 3)
    assert Packet.decode(packet.encode()) == packet


def test_payload_limit():
    """A packet never exceeds 1200 bytes."""
    assert MAX_PAYLOAD_SIZE == 1190
    with pytest.raises(ValueError):
        Packet(PacketType.CHAT, 1, 0, 0, b"x" * 1191).encode()


def test_sequence_numbers_are_counted_per_type_and_wrap_around():
    """seq has 2 bytes, so 65535 is followed by 0."""
    router = PacketRouter(AsyncMock())
    assert router.new_packet(PacketType.PING).seq == 0
    assert router.new_packet(PacketType.CHAT).seq == 0
    for _ in range(65535):
        last = router.new_packet(PacketType.PING)
    assert last.seq == 65535
    assert router.new_packet(PacketType.PING).seq == 0


@pytest.mark.parametrize("data", [
    b"", b"short", bytes([99, 2, 0, 0, 0, 1, 0, 0, 0, 0]),
    Packet(PacketType.LEAVE, sender_id=4, seq=0, timestamp=0).encode()])
def test_invalid_packets_are_ignored(data):
    """Too short, unknown type, or a peer that speaks for somebody else."""
    router = PacketRouter(AsyncMock())
    router.on_any_packet = Mock()
    router.register(PacketType.LEAVE, Mock())
    router.handle_data(2, data)
    router.on_any_packet.assert_not_called()
