"""Tests for fragmentation, reassembly, wraparound, and PacketRouter."""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.protocol.fragments import (MAX_FRAGMENTS, MAX_MESSAGE_SIZE,
                                    FragmentReassembler, is_newer_seq,
                                    split_into_packets)
from app.protocol.packet import MAX_PAYLOAD_SIZE, Packet, PacketType
from app.protocol.packet_router import PacketRouter


def test_is_newer_seq_handles_16_bit_wraparound():
    """65535 -> 0 is newer; equal values and backwards jumps are not."""
    assert is_newer_seq(1, 0) is True
    assert is_newer_seq(0, 65535) is True
    assert is_newer_seq(10, 65530) is True
    assert is_newer_seq(65535, 0) is False
    assert is_newer_seq(5, 5) is False
    assert is_newer_seq(32767, 0) is True
    assert is_newer_seq(32768, 0) is False


def test_split_and_rebuild_in_order_and_out_of_order():
    """Fragments share seq and timestamp, and order of arrival does not matter."""
    data = bytes(range(256)) * 15  # 3840 bytes -> 4 fragments
    packets = split_into_packets(PacketType.SCREEN, 2, 7, 9999, data)
    assert len(packets) == 4
    assert [p.frag_index for p in packets] == [0, 1, 2, 3]
    assert {p.frag_count for p in packets} == {4}
    assert {p.seq for p in packets} == {7}
    assert {p.timestamp for p in packets} == {9999}
    assert all(len(p.payload) <= MAX_PAYLOAD_SIZE for p in packets)

    reassembler = FragmentReassembler()
    for p in (packets[3], packets[1], packets[0]):
        assert reassembler.add(p) is None
    assert reassembler.add(packets[2]) == data


def test_split_empty_and_over_limit():
    """Empty data produces one packet; >255 fragments raises ValueError."""
    packets = split_into_packets(PacketType.SCREEN, 1, 0, 0, b"")
    assert len(packets) == 1
    assert packets[0].payload == b""
    assert packets[0].frag_index == 0
    assert packets[0].frag_count == 1
    assert MAX_MESSAGE_SIZE == MAX_FRAGMENTS * MAX_PAYLOAD_SIZE

    with pytest.raises(ValueError):
        split_into_packets(
            PacketType.SCREEN, 1, 0, 0, b"x" * (MAX_MESSAGE_SIZE + 1))


def test_duplicates_are_ignored():
    """Repeated fragments do not complete a message early or corrupt it."""
    data = b"a" * (MAX_PAYLOAD_SIZE + 10)
    p0, p1 = split_into_packets(PacketType.SCREEN, 1, 1, 100, data)
    reassembler = FragmentReassembler()
    assert reassembler.add(p0) is None
    assert reassembler.add(p0) is None
    assert reassembler.add(p1) == data
    assert reassembler.add(p1) is None


def test_missing_fragment_dropped_when_newer_message_arrives():
    """Lost UDP fragments are never awaited once a newer seq appears."""
    old_packets = split_into_packets(
        PacketType.SCREEN, 1, 10, 1, b"x" * (MAX_PAYLOAD_SIZE + 5))
    new_data = b"new-frame"
    new_packet = split_into_packets(
        PacketType.SCREEN, 1, 11, 2, new_data)[0]

    reassembler = FragmentReassembler()
    assert reassembler.add(old_packets[0]) is None
    assert reassembler.add(new_packet) == new_data
    # Late arrival of the old missing fragment must not complete seq 10.
    assert reassembler.add(old_packets[1]) is None


def test_invalid_fragment_headers_are_ignored():
    """frag_count 0, frag_index >= frag_count, and inconsistent frag_count fail."""
    reassembler = FragmentReassembler()
    assert reassembler.add(
        Packet(PacketType.SCREEN, 1, 5, 0, b"bad", frag_index=0, frag_count=0)
    ) is None
    assert reassembler.add(
        Packet(PacketType.SCREEN, 1, 5, 0, b"bad", frag_index=2, frag_count=2)
    ) is None

    valid_p0 = Packet(
        PacketType.SCREEN, 1, 5, 0, b"ok", frag_index=0, frag_count=2)
    bad_count_p1 = Packet(
        PacketType.SCREEN, 1, 5, 0, b"no", frag_index=1, frag_count=3)
    valid_p1 = Packet(
        PacketType.SCREEN, 1, 5, 0, b"!!", frag_index=1, frag_count=2)
    assert reassembler.add(valid_p0) is None
    assert reassembler.add(bad_count_p1) is None
    assert reassembler.add(valid_p1) == b"ok!!"


def test_older_message_never_replaces_newer_across_wraparound():
    """seq 0 is newer than 65535; late 65535 fragments are dropped."""
    reassembler = FragmentReassembler()
    p_wrap = split_into_packets(PacketType.SCREEN, 1, 0, 200, b"wrap")[0]
    p_old = split_into_packets(PacketType.SCREEN, 1, 65535, 100, b"old")[0]

    assert reassembler.add(p_wrap) == b"wrap"
    assert reassembler.add(p_old) is None


def test_streams_are_isolated_per_peer_and_packet_type():
    """SCREEN and VIDEO streams and different peers never collide."""
    reassembler = FragmentReassembler()
    s1 = split_into_packets(PacketType.SCREEN, 1, 0, 0, b"screen-1")[0]
    v1 = split_into_packets(PacketType.VIDEO, 1, 0, 0, b"video-1")[0]
    s2 = split_into_packets(PacketType.SCREEN, 2, 0, 0, b"screen-2")[0]
    assert reassembler.add(s1) == b"screen-1"
    assert reassembler.add(v1) == b"video-1"
    assert reassembler.add(s2) == b"screen-2"


def test_forget_peer_allows_reused_sender_id():
    """A new owner of sender_id starting at seq 0 is accepted after forget."""
    reassembler = FragmentReassembler()
    assert reassembler.add(
        split_into_packets(PacketType.SCREEN, 2, 50, 0, b"old-owner")[0]
    ) == b"old-owner"
    assert reassembler.add(
        split_into_packets(PacketType.SCREEN, 2, 0, 0, b"ignored")[0]
    ) is None

    reassembler.forget_peer(2)
    assert reassembler.add(
        split_into_packets(PacketType.SCREEN, 2, 0, 0, b"new-owner")[0]
    ) == b"new-owner"


def test_router_send_fragmented_and_register_message_roundtrip():
    """send_fragmented reaches multiple peers and keeps on_any_packet intact."""
    async def scenario():
        sent: list[tuple[int, bytes]] = []
        sender_pm = AsyncMock()
        sender_pm.send.side_effect = (
            lambda pid, data: sent.append((pid, data)))
        sender = PacketRouter(sender_pm)
        sender.local_id = 1

        receiver = PacketRouter(AsyncMock())
        receiver.on_any_packet = Mock()
        received: list[tuple[int, bytes]] = []
        receiver.register_message(
            PacketType.SCREEN,
            lambda sid, payload: received.append((sid, payload)))

        payload = b"J" * (MAX_PAYLOAD_SIZE * 3 + 25)
        await sender.send_fragmented(
            [2, 3], PacketType.SCREEN, payload, spread_seconds=0.04)

        peer2_datagrams = [d for pid, d in sent if pid == 2]
        peer3_datagrams = [d for pid, d in sent if pid == 3]
        assert len(peer2_datagrams) == 4
        assert len(peer3_datagrams) == 4
        assert {Packet.decode(d).seq for d in peer2_datagrams} == {0}

        for datagram in peer2_datagrams:
            receiver.handle_data(1, datagram)
        assert received == [(1, payload)]
        assert receiver.on_any_packet.call_count == 4

        # After forget_peer(), a fresh message with seq=0 is accepted again.
        receiver.forget_peer(1)
        receiver.handle_data(
            1, split_into_packets(PacketType.SCREEN, 1, 0, 0, b"again")[0].encode())
        assert received[-1] == (1, b"again")

    asyncio.run(scenario())
