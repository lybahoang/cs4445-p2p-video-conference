"""Tests for MediaStateService (bitmask, repetition, ordering, lifecycle)."""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.protocol.packet import Packet, PacketType
from app.protocol.packet_router import PacketRouter
from app.services import media_state_service
from app.services.media_state_service import (BIT_CAMERA, BIT_MICROPHONE,
                                              BIT_SCREEN, MediaStateService)


@pytest.fixture(autouse=True)
def fast_interval(monkeypatch):
    """Shorten the periodic MEDIA_STATE interval so tests run quickly."""
    monkeypatch.setattr(media_state_service, "MEDIA_STATE_INTERVAL", 0.03)


def make_service():
    """Return (service, router, sent_log) using a fake PeerManager."""
    sent: list[tuple[int, Packet]] = []
    pm = AsyncMock()
    pm.send.side_effect = lambda pid, data: sent.append(
        (pid, Packet.decode(data)))
    router = PacketRouter(pm)
    router.local_id = 1
    service = MediaStateService(router)
    return service, router, sent


def deliver(router: PacketRouter, peer_id: int, seq: int, payload: bytes) -> None:
    """Deliver a raw MEDIA_STATE packet from `peer_id` into `router`."""
    router.handle_data(
        peer_id, Packet(PacketType.MEDIA_STATE, peer_id, seq, 0, payload).encode())


def test_bits_and_idempotent_set_screen():
    """Screen bit preserves mic/camera bits and ignores duplicate transitions."""
    async def scenario():
        service, _, sent = make_service()
        service.add_peer(2)
        await asyncio.sleep(0)
        sent.clear()

        service._local_bits = BIT_MICROPHONE | BIT_CAMERA
        await service.set_screen(True)
        assert service.local_bits == (BIT_MICROPHONE | BIT_CAMERA | BIT_SCREEN)
        assert len(sent) == 1
        assert sent[0][1].payload == bytes(
            [BIT_MICROPHONE | BIT_CAMERA | BIT_SCREEN])

        # Setting True again does not send another packet.
        await service.set_screen(True)
        assert len(sent) == 1

        await service.set_screen(False)
        assert service.local_bits == (BIT_MICROPHONE | BIT_CAMERA)
        assert sent[-1][1].payload == bytes([BIT_MICROPHONE | BIT_CAMERA])
        await service.reset()

    asyncio.run(scenario())


def test_sends_to_newly_connected_peer_and_repeats_periodically():
    """Late joiner gets the current state immediately and then every interval."""
    async def scenario():
        service, _, sent = make_service()
        await service.set_screen(True)
        assert sent == []  # nobody connected yet

        service.add_peer(2)
        await asyncio.sleep(0.08)
        peer2_packets = [p for pid, p in sent if pid == 2]
        assert len(peer2_packets) >= 3
        assert all(p.payload == bytes([BIT_SCREEN]) for p in peer2_packets)
        await service.reset()

    asyncio.run(scenario())


def test_lost_packet_corrected_by_next_repeat_and_old_packets_ignored():
    """Wraparound ordering drops stale packets while allowing newer repeats."""
    service, router, _ = make_service()
    listener = Mock()
    service.add_listener(listener)

    # First packet (screen on) is "lost"; next repeat corrects the receiver.
    deliver(router, 2, 65535, bytes([BIT_SCREEN]))
    assert service.remote_bits(2) == BIT_SCREEN
    assert service.peers_with(BIT_SCREEN) == [2]

    # Duplicate and older seq are ignored.
    deliver(router, 2, 65535, bytes([0]))
    deliver(router, 2, 65534, bytes([0]))
    assert service.remote_bits(2) == BIT_SCREEN

    # Invalid payload sizes are ignored.
    deliver(router, 2, 0, b"")
    deliver(router, 2, 0, b"\x00\x01")
    assert service.remote_bits(2) == BIT_SCREEN

    # Wrapped newer seq 0 turns screen off.
    deliver(router, 2, 0, bytes([0]))
    assert service.remote_bits(2) == 0
    assert service.peers_with(BIT_SCREEN) == []
    assert listener.call_args_list == [
        ((2, BIT_SCREEN),),
        ((2, 0),),
    ]


def test_early_packet_before_add_peer_is_preserved():
    """add_peer() must not wipe state that arrived before watch()/add_peer()."""
    async def scenario():
        service, router, _ = make_service()
        deliver(router, 3, 0, bytes([BIT_SCREEN]))
        service.add_peer(3)
        await asyncio.sleep(0)
        assert service.remote_bits(3) == BIT_SCREEN
        await service.reset()

    asyncio.run(scenario())


def test_remove_peer_clears_state_and_allows_reused_sender_id():
    """A reused sender_id starting at seq 0 works after remove_peer()."""
    async def scenario():
        service, router, _ = make_service()
        listener = Mock()
        service.add_listener(listener)
        service.add_peer(2)
        deliver(router, 2, 100, bytes([BIT_SCREEN]))
        assert service.remote_bits(2) == BIT_SCREEN

        service.remove_peer(2)
        assert service.remote_bits(2) == 0
        assert listener.call_args_list[-1] == ((2, 0),)

        deliver(router, 2, 0, bytes([BIT_CAMERA]))
        assert service.remote_bits(2) == BIT_CAMERA
        await service.reset()

    asyncio.run(scenario())


def test_reset_stops_periodic_task_and_clears_all_bits():
    """After reset(), all 3 local bits are 0 and no MEDIA_STATE is sent."""
    async def scenario():
        service, router, sent = make_service()
        listener = Mock()
        service.add_listener(listener)
        service._local_bits = BIT_MICROPHONE | BIT_CAMERA | BIT_SCREEN
        service.add_peer(2)
        deliver(router, 2, 1, bytes([BIT_SCREEN]))
        await asyncio.sleep(0)

        await service.reset()
        assert service.local_bits == 0
        assert service.remote_bits(2) == 0
        assert listener.call_args_list[-1] == ((2, 0),)

        sent.clear()
        await asyncio.sleep(0.08)
        assert sent == []

    asyncio.run(scenario())
