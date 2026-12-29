"""Tests for RoomController using fakes, so no Internet is needed."""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.models import Member, PeerState, PeerStatus, SignalDescription
from app.room.room_controller import RoomController
from app.signaling.signaling_client import SignalingError


def make_controller():
    """Return (controller, fake signaling client) with a fake PeerManager."""
    signaling = AsyncMock()
    signaling.generate_room_id = Mock(side_effect=["id-1", "id-2"])
    return RoomController(signaling, AsyncMock()), signaling


def test_creator_gets_sender_id_1():
    """Main flow: the room is written and the creator is member 1."""
    controller, signaling = make_controller()
    room = asyncio.run(controller.create_room(" Team ", "An", Mock()))
    assert (room.room_id, room.title) == ("id-1", "Team")
    assert controller.local_member.sender_id == 1
    signaling.create_room.assert_awaited_once()


def test_empty_title_writes_nothing():
    """A1: invalid input never reaches Firebase."""
    controller, signaling = make_controller()
    with pytest.raises(ValueError):
        asyncio.run(controller.create_room("   ", "An", Mock()))
    signaling.create_room.assert_not_awaited()


def test_failure_cleans_up_and_allows_retry():
    """E1: the partial room is deleted and the user can try again."""
    controller, signaling = make_controller()
    signaling.subscribe_members.side_effect = [SignalingError(), None]
    with pytest.raises(SignalingError):
        asyncio.run(controller.create_room("Team", "An", Mock()))
    signaling.delete_room.assert_awaited_once_with("id-1")
    room = asyncio.run(controller.create_room("Team", "An", Mock()))
    assert room.room_id == "id-2"


def test_member_leaving_closes_only_their_connection():
    """A departed peer is disconnected and removed from the UI states."""
    async def scenario():
        signaling, peers, on_peers = AsyncMock(), AsyncMock(), Mock()
        signaling.generate_room_id = Mock(return_value="id-1")
        peers.accept_offer.side_effect = lambda room, me, sid, *rest: PeerState(
            Member(sid, f"Peer {sid}"), PeerStatus.CONNECTED)
        controller = RoomController(signaling, peers)
        await controller.create_room("Team", "An", Mock(), on_peers)
        members_changed = signaling.subscribe_members.await_args.args[1]
        offer_received = signaling.subscribe_offers.await_args.args[2]

        an, binh, chi = Member(1, "An"), Member(2, "Binh"), Member(3, "Chi")
        members_changed([an, binh, chi])
        offer_received(2, SignalDescription("u2", "p2"))
        offer_received(3, SignalDescription("u3", "p3"))
        await asyncio.sleep(0.01)
        members_changed([an, chi])
        await asyncio.sleep(0.01)

        peers.close_peer.assert_awaited_once_with(2)
        assert [s.member for s in on_peers.call_args.args[0]] == [chi]

    asyncio.run(scenario())
