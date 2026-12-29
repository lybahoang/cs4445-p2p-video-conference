"""Tests for UC2 (Join a Meeting) in RoomController. No Internet is needed.

SignalingClient and PeerManager are replaced by fakes, so each test can choose
exactly what "the network" does and check how the controller reacts.
"""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.models import Member, PeerState, PeerStatus, Room, SignalDescription
from app.room.room_controller import AllConnectionsFailedError, RoomController
from app.signaling.signaling_client import (RoomFullError, RoomNotFoundError,
                                            SignalingError)

ROOM_ID = "0123456789abcdef" * 2
AN, BINH, ME = Member(1, "An"), Member(2, "Binh"), Member(3, "Chi")


def connected(member: Member) -> PeerState:
    """Return a successful connection state for `member`."""
    return PeerState(member, PeerStatus.CONNECTED, candidate_type="host")


def failed(member: Member) -> PeerState:
    """Return a failed connection state for `member`."""
    return PeerState(member, PeerStatus.FAILED, reason="ICE failed")


def make_controller(connect):
    """Return (controller, fake signaling, fake peer manager).

    Args:
        connect: async function(member) used for each connection attempt.
    """
    signaling, peers = AsyncMock(), AsyncMock()
    signaling.join_room.return_value = (Room(ROOM_ID, "Team"), ME, [AN, BINH])

    async def connect_as_joiner(room_id, my_id, member, client):
        return await connect(member)

    peers.connect_as_joiner.side_effect = connect_as_joiner
    return RoomController(signaling, peers), signaling, peers


def assert_nothing_left(controller, signaling, peers):
    """Check the failure postconditions of UC2."""
    signaling.stop_listening.assert_awaited()
    peers.close_all.assert_awaited()
    signaling.delete_member_signals.assert_awaited_once_with(ROOM_ID, 3, [1, 2])
    signaling.remove_member.assert_awaited_once_with(ROOM_ID, 3)
    assert controller.room is None and controller.members == []


@pytest.mark.parametrize("room_id, name", [
    ("", "Chi"), ("not-a-room-id", "Chi"), (ROOM_ID, "  ")])
def test_e1_invalid_input_never_reaches_firebase(room_id, name):
    """E1: malformed input is rejected before any network access."""
    controller, signaling, _ = make_controller(AsyncMock())
    with pytest.raises(ValueError):
        asyncio.run(controller.join_room(room_id, name, Mock(), Mock()))
    signaling.join_room.assert_not_awaited()


@pytest.mark.parametrize("error", [RoomNotFoundError, RoomFullError])
def test_e2_e3_user_can_try_again(error):
    """E2/E3: nothing was registered, so nothing is removed; retry works."""
    async def connect(member):
        return connected(member)

    async def scenario():
        controller, signaling, _ = make_controller(connect)
        success = signaling.join_room.return_value
        signaling.join_room.side_effect = [error(), success]
        with pytest.raises(error):
            await controller.join_room(ROOM_ID, "Chi", Mock(), Mock())
        signaling.remove_member.assert_not_awaited()
        room, _ = await controller.join_room(ROOM_ID, "Chi", Mock(), Mock())
        assert room.title == "Team"

    asyncio.run(scenario())


def test_a2_partial_connection_stays_in_room():
    """A2: one success is enough, and the failed peer keeps its reason."""
    async def connect(member):
        return connected(member) if member == AN else failed(member)

    controller, signaling, _ = make_controller(connect)
    _, states = asyncio.run(
        controller.join_room(ROOM_ID, "Chi", Mock(), Mock()))
    assert states == [connected(AN), failed(BINH)]
    assert controller.members == [AN, BINH, ME]
    signaling.remove_member.assert_not_awaited()


def test_e4_stops_the_other_attempts_and_cleans_up():
    """E4: Firebase fails for one peer while another is still connecting."""
    stopped = []

    async def connect(member):
        if member == AN:
            await asyncio.sleep(0)  # let the attempt for Binh start
            raise SignalingError("offline")
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            stopped.append(member)
            raise

    controller, signaling, peers = make_controller(connect)
    with pytest.raises(SignalingError):
        asyncio.run(controller.join_room(ROOM_ID, "Chi", Mock(), Mock()))
    assert stopped == [BINH]
    assert_nothing_left(controller, signaling, peers)


def test_e5_all_failed_reports_reasons_and_cleans_up():
    """E5: the user is removed and sees why every peer failed."""
    async def connect(member):
        return failed(member)

    controller, signaling, peers = make_controller(connect)
    with pytest.raises(AllConnectionsFailedError, match="Binh: ICE failed"):
        asyncio.run(controller.join_room(ROOM_ID, "Chi", Mock(), Mock()))
    assert_nothing_left(controller, signaling, peers)


def test_closing_the_app_while_joining_cleans_up():
    """leave_room() stops a join in progress and removes the membership."""
    async def scenario():
        controller, signaling, peers = make_controller(
            lambda member: asyncio.sleep(60))
        join = asyncio.create_task(
            controller.join_room(ROOM_ID, "Chi", Mock(), Mock()))
        await asyncio.sleep(0.01)
        await controller.leave_room()
        assert join.cancelled()
        assert_nothing_left(controller, signaling, peers)

    asyncio.run(scenario())


def test_offer_is_answered_while_still_joining():
    """Step 9: a 4th user who joins during our join also gets an answer."""
    dung = Member(4, "Dung")

    async def scenario():
        others_done = asyncio.Event()

        async def connect(member):
            await others_done.wait()
            return connected(member)

        controller, signaling, peers = make_controller(connect)
        peers.accept_offer.return_value = connected(Member(4, "Peer 4"))
        join = asyncio.create_task(
            controller.join_room(ROOM_ID, "Chi", Mock(), Mock()))
        await asyncio.sleep(0.01)
        signaling.subscribe_members.await_args.args[1]([AN, BINH, ME, dung])
        signaling.subscribe_offers.await_args.args[2](
            4, SignalDescription("u", "p"))
        await asyncio.sleep(0.01)
        peers.accept_offer.assert_awaited_once()
        others_done.set()
        _, states = await join
        assert {s.member for s in states} == {AN, BINH, dung}

    asyncio.run(scenario())
