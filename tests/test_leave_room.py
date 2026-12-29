"""Tests for UC3 (Leave a Meeting). No Internet is needed.

SignalingClient and PeerManager are replaced by fakes. PacketRouter and
PresenceService are real: a test plays the role of a remote peer by handing
raw packets to PacketRouter.
"""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.models import Member, PeerState, PeerStatus, Room, SignalDescription
from app.protocol.packet import Packet, PacketType
from app.room import room_controller
from app.room.room_controller import RoomController
from app.services import presence_service
from app.signaling.signaling_client import (RoomNotFoundError, SignalingClient,
                                            SignalingError)

ROOM_ID = "0123456789abcdef" * 2
AN, BINH, ME = Member(1, "An"), Member(2, "Binh"), Member(3, "Chi")


@pytest.fixture(autouse=True)
def short_times(monkeypatch):
    """Replace seconds by milliseconds so that the tests run quickly."""
    monkeypatch.setattr(presence_service, "PING_INTERVAL", 0.02)
    monkeypatch.setattr(presence_service, "PEER_TIMEOUT", 0.1)
    monkeypatch.setattr(presence_service, "LEAVE_REPEAT_INTERVAL", 0.001)
    monkeypatch.setattr(room_controller, "LEFTOVER_DELAY", 0.05)
    monkeypatch.setattr(room_controller, "LEFTOVER_RETRY_INTERVAL", 0.01)


class Meeting:
    """We are member 3 (Chi), connected to An and Binh."""

    def __init__(self) -> None:
        """Create the controller with fakes that record every call in order."""
        self.log = []
        self.signaling, self.peers = AsyncMock(), AsyncMock()
        self.signaling.join_room.return_value = (
            Room(ROOM_ID, "Team"), ME, [AN, BINH])
        self.signaling.remove_leftover_member.return_value = True
        self.peers.connect_as_joiner.side_effect = (
            lambda room, my_id, member, client: PeerState(
                member, PeerStatus.CONNECTED))
        self.peers.send.side_effect = (
            lambda peer_id, data: self.log.append((peer_id, data)))
        for fake, name in (
            (self.peers, "close_all"),
            (self.signaling, "delete_member_signals"),
            (self.signaling, "remove_member"),
            (self.signaling, "delete_room_if_empty"),
        ):
            getattr(fake, name).side_effect = (
                lambda *args, name=name: self.log.append(name))
        self.on_members = Mock()
        self.controller = RoomController(self.signaling, self.peers)
        self.controller.on_removed = Mock()

    async def join(self) -> "Meeting":
        """Enter the room through UC2."""
        await self.controller.join_room(
            ROOM_ID, "Chi", self.on_members, Mock())
        return self

    def receive(self, peer_id: int, kind: PacketType) -> None:
        """Pretend that a packet from `peer_id` has arrived over UDP."""
        self.peers.on_data(peer_id, Packet(kind, peer_id, 0, 0).encode())

    def list_changes(self, *members: Member) -> None:
        """Pretend that Firebase has sent a new member list."""
        self.signaling.subscribe_members.await_args.args[1](list(members))

    async def stay_alive(self, *peer_ids: int) -> None:
        """Let these peers send PONG packets for 3 timeouts."""
        for _ in range(30):
            for peer_id in peer_ids:
                self.receive(peer_id, PacketType.PONG)
            await asyncio.sleep(0.01)


def leave_packets(log):
    """Return (receiver, packet) for every LEAVE packet in the log."""
    sent = [(e[0], Packet.decode(e[1])) for e in log if isinstance(e, tuple)]
    return [(to, p) for to, p in sent if p.type == PacketType.LEAVE]


def test_main_flow_runs_in_the_specified_order():
    """Steps 5-10: LEAVE x3, close, signaling data, membership, room check."""
    async def scenario():
        meeting = await Meeting().join()
        assert await meeting.controller.leave_room() is True

        packets = leave_packets(meeting.log)
        assert sorted(to for to, _ in packets) == [1, 1, 1, 2, 2, 2]
        assert len({p.seq for _, p in packets}) == 1
        assert all(p.sender_id == 3 and not p.payload for _, p in packets)
        assert meeting.log[-4:] == [
            "close_all", "delete_member_signals", "remove_member",
            "delete_room_if_empty"]
        assert meeting.controller.room is None
        await meeting.join()  # the user may enter a room again

    asyncio.run(scenario())


def test_leaving_twice_cleans_up_once():
    """The window is closed while 'Leave Meeting' is still working."""
    async def scenario():
        meeting = await Meeting().join()
        await asyncio.gather(
            meeting.controller.leave_room(), meeting.controller.leave_room())
        assert meeting.log.count("remove_member") == 1

    asyncio.run(scenario())


def test_e1_user_leaves_even_without_firebase(monkeypatch):
    """E1/BR2: errors and endless requests never keep the user in the room."""
    monkeypatch.setattr(room_controller, "LEAVE_TIMEOUT", 0.05)

    async def never_answers(*args):
        await asyncio.sleep(60)

    async def scenario():
        for problem in (SignalingError("offline"), never_answers):
            meeting = await Meeting().join()
            meeting.signaling.remove_member.side_effect = problem
            assert await meeting.controller.leave_room() is False
            assert meeting.controller.room is None

    asyncio.run(scenario())


def test_leave_packet_closes_only_that_connection():
    """Steps 6 and 9: the repeated copies change nothing."""
    async def scenario():
        meeting = await Meeting().join()
        for _ in range(3):
            meeting.receive(1, PacketType.LEAVE)
        await asyncio.sleep(0)
        meeting.peers.close_peer.assert_awaited_once_with(1)
        assert meeting.controller.members == [BINH, ME]
        meeting.list_changes(BINH, ME)
        await meeting.stay_alive(2)
        meeting.signaling.remove_leftover_member.assert_not_awaited()
        assert meeting.on_members.call_args.args[0] == [BINH, ME]

    asyncio.run(scenario())


def test_e1_others_remove_data_that_stays_after_leave():
    """BR5: the leaver could not reach Firebase, so we clean up."""
    async def scenario():
        meeting = await Meeting().join()
        meeting.receive(1, PacketType.LEAVE)
        await meeting.stay_alive(2)
        meeting.signaling.remove_leftover_member.assert_awaited_once_with(
            ROOM_ID, ME, AN)

    asyncio.run(scenario())


def test_e3_silent_peer_is_removed_and_the_active_one_stays():
    """E3: An crashes; Binh keeps answering. A failed removal is retried."""
    async def scenario():
        meeting = await Meeting().join()
        meeting.signaling.remove_leftover_member.side_effect = [
            SignalingError("offline"), True]
        await meeting.stay_alive(2)
        assert meeting.controller.members == [BINH, ME]
        assert meeting.signaling.remove_leftover_member.await_count == 2
        meeting.peers.close_peer.assert_awaited_once_with(1)

    asyncio.run(scenario())


def test_new_owner_of_a_departed_sender_id_is_not_removed():
    """BR3: sender_id 1 is reused before our clean-up for An has started."""
    async def scenario():
        meeting = await Meeting().join()
        meeting.peers.accept_offer.return_value = PeerState(
            Member(1, "Peer 1"), PeerStatus.CONNECTED)
        meeting.receive(1, PacketType.LEAVE)
        dung = Member(1, "Dung")
        meeting.list_changes(dung, BINH, ME)
        meeting.signaling.subscribe_offers.await_args.args[2](
            1, SignalDescription("u", "p"))
        await meeting.stay_alive(1, 2)
        meeting.signaling.remove_leftover_member.assert_not_awaited()
        assert meeting.controller.members == [dung, BINH, ME]

    asyncio.run(scenario())


@pytest.mark.parametrize("told_by_list", [True, False])
def test_removed_by_the_others(told_by_list):
    """Our network was down: go home and do not touch Firebase."""
    async def scenario():
        meeting = await Meeting().join()
        if told_by_list:
            meeting.list_changes(AN, BINH)
            await asyncio.sleep(0.05)
        else:
            meeting.signaling.remove_leftover_member.return_value = False
            await asyncio.sleep(0.2)
        meeting.controller.on_removed.assert_called_once_with()
        assert meeting.controller.room is None
        meeting.signaling.remove_member.assert_not_awaited()

    asyncio.run(scenario())


def make_client(*replies):
    """Return a SignalingClient whose reads with ETag give `replies`."""
    client = SignalingClient("https://example.invalid")
    client._request = AsyncMock(return_value="Team")
    client._request_with_etag = AsyncMock(
        side_effect=[(r, f"etag-{i}") for i, r in enumerate(replies)])
    client._conditional_put = AsyncMock(return_value=200)
    return client


def test_a3_room_is_deleted_only_while_it_is_empty():
    """BR4: after a conflict (412) the room is checked again."""
    client = make_client({"title": "Team"}, {"title": "Team"})
    client._conditional_put.side_effect = [412, 200]
    asyncio.run(client.delete_room_if_empty("r"))
    client._conditional_put.assert_awaited_with("rooms/r", None, "etag-1")

    client = make_client({"title": "Team", "members": {"m1": {"name": "An"}}})
    asyncio.run(client.delete_room_if_empty("r"))
    client._conditional_put.assert_not_awaited()


def test_joining_a_room_that_is_being_deleted():
    """The user sees 'Room not found' instead of creating a broken room."""
    client = make_client(None)
    with pytest.raises(RoomNotFoundError):
        asyncio.run(client.join_room("r", "Dung"))
    client._conditional_put.assert_not_awaited()


def test_leftover_removal_is_refused_if_we_were_removed_first():
    """Two peers lost contact; only the first one may remove the other."""
    client = make_client({"m1": {"name": "An"}})
    assert asyncio.run(client.remove_leftover_member("r", ME, AN)) is False
    client._conditional_put.assert_not_awaited()

    client = make_client({"m1": {"name": "An"}, "m3": {"name": "Chi"}})
    assert asyncio.run(client.remove_leftover_member("r", ME, AN)) is True
    client._conditional_put.assert_awaited_once_with(
        "rooms/r/members", {"m3": {"name": "Chi"}}, "etag-0")
