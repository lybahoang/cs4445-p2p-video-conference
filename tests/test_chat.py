"""Tests for UC4 (Send/Receive Chat Messages). No Internet is needed.

Most tests connect several real ChatServices through a fake network that can
lose, repeat or block packets.
"""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.models import Member, PeerState, PeerStatus, Room
from app.network.peer_manager import PeerManager
from app.protocol.packet import Packet, PacketType, is_newer_seq
from app.protocol.packet_router import PacketRouter
from app.room.room_controller import RoomController
from app.services import chat_service
from app.services.chat_service import ChatService, NoRecipientError

AN, BINH, CHI = Member(1, "An"), Member(2, "Binh"), Member(3, "Chi")


@pytest.fixture(autouse=True)
def short_times(monkeypatch):
    """Replace seconds by milliseconds so that the tests run quickly."""
    monkeypatch.setattr(chat_service, "CHAT_ACK_TIMEOUT", 0.01)
    monkeypatch.setattr(chat_service, "CHAT_MAX_ACK_TIMEOUT", 0.02)


class Network:
    """Connects everyone. `copies(from, to, packet)` says how many arrive."""

    def __init__(self, *members: Member, copies=lambda *args: 1) -> None:
        """Create one ChatService per member and connect them all."""
        self.copies = copies
        self.log = []  # (from, to, packet) for every send, even if lost
        self.peers, self.chats, self.routers = {}, {}, {}
        self.received = {m.sender_id: [] for m in members}
        for me in members:
            self._add(me)
        for me in members:
            for other in members:
                if other != me:
                    self.chats[me.sender_id].add_peer(other)

    def _add(self, me: Member) -> None:
        my_id = me.sender_id

        async def send(to, data):
            packet = Packet.decode(data)
            self.log.append((my_id, to, packet))
            await asyncio.sleep(0)
            for _ in range(self.copies(my_id, to, packet)):
                self.peers[to].on_data(my_id, data)

        self.peers[my_id] = Mock(send=send)
        router = self.routers[my_id] = PacketRouter(self.peers[my_id])
        router.local_id = my_id
        self.chats[my_id] = ChatService(
            router, on_message=self.received[my_id].append,
            on_delivery_change=Mock())

    def texts(self, member: Member) -> list[tuple[str, str]]:
        """Return (sender name, text) for everything a member has received."""
        return [(m.sender.name, m.text)
                for m in self.received[member.sender_id]]

    def sent(self, kind: PacketType, to: Member) -> list[int]:
        """Return the seq of every packet of one type sent to a member."""
        return [p.seq for _, receiver, p in self.log
                if p.type == kind and receiver == to.sender_id]


def test_message_reaches_everyone_and_is_acknowledged():
    """Main flow: one CHAT and one ACK per recipient."""
    async def scenario():
        net = Network(AN, BINH, CHI)
        message = net.chats[1].send(AN, "  Chào cả nhóm 👋 ", [BINH, CHI])
        assert message.waiting_for == [BINH, CHI]
        await asyncio.sleep(0.05)
        for member in (BINH, CHI):
            assert net.texts(member) == [("An", "Chào cả nhóm 👋")]
            assert net.sent(PacketType.CHAT, member) == [0]
        assert net.sent(PacketType.ACK, AN) == [0, 0]
        assert not message.waiting_for and not message.not_delivered_to

    asyncio.run(scenario())


@pytest.mark.parametrize("lost", [PacketType.CHAT, PacketType.ACK])
def test_e3_lost_packets_are_repaired(lost):
    """The first two packets of one type are lost; the text appears once."""
    seen = []

    def copies(_sender, _to, packet):
        if packet.type == lost:
            seen.append(packet)
            return 0 if len(seen) <= 2 else 1
        return 1

    async def scenario():
        net = Network(AN, BINH, copies=copies)
        message = net.chats[1].send(AN, "Hello", [BINH])
        await asyncio.sleep(0.15)
        assert net.sent(PacketType.CHAT, BINH) == [0, 0, 0]  # same seq
        assert net.texts(BINH) == [("An", "Hello")]
        assert not message.waiting_for and not message.not_delivered_to

    asyncio.run(scenario())


def test_messages_stay_in_order_on_a_bad_network():
    """BR3, BR4 and seq wrap-around: every third packet is lost, rest twice."""
    count = 0

    def copies(*_args):
        nonlocal count
        count += 1
        return 0 if count % 3 == 0 else 2

    async def scenario():
        net = Network(AN, BINH, copies=copies)
        net.routers[1]._next_seq[PacketType.CHAT] = 65534
        for number in range(6):
            net.chats[1].send(AN, str(number), [BINH])
        await asyncio.sleep(0.4)
        assert [text for _, text in net.texts(BINH)] == list("012345")

    asyncio.run(scenario())


def test_e4_one_unreachable_peer_does_not_delay_the_others():
    """Binh never answers: 5 attempts, while Chi gets both messages."""
    async def scenario():
        net = Network(AN, BINH, CHI, copies=lambda _from, to, _p: to != 2)
        first = net.chats[1].send(AN, "one", [BINH, CHI])
        net.chats[1].send(AN, "two", [BINH, CHI])
        await asyncio.sleep(0.005)
        assert [text for _, text in net.texts(CHI)] == ["one", "two"]
        assert first.waiting_for == [BINH]
        await asyncio.sleep(0.4)
        assert first.not_delivered_to == [BINH] and not first.waiting_for
        assert net.sent(PacketType.CHAT, BINH) == [0] * 5 + [1] * 5

    asyncio.run(scenario())


def test_e4_peer_leaves_before_answering():
    """All of its pending messages are reported and nothing more is sent."""
    async def scenario():
        net = Network(AN, BINH, copies=lambda *args: 0)
        messages = [net.chats[1].send(AN, t, [BINH]) for t in ("a", "b")]
        await asyncio.sleep(0.005)
        net.chats[1].remove_peer(2)
        assert [m.not_delivered_to for m in messages] == [[BINH], [BINH]]
        packets = len(net.log)
        await asyncio.sleep(0.05)
        assert len(net.log) == packets

    asyncio.run(scenario())


def test_new_owner_of_a_sender_id_starts_from_zero():
    """A low seq from a new person is not mistaken for a duplicate."""
    async def scenario():
        net = Network(AN, BINH)
        net.routers[1]._next_seq[PacketType.CHAT] = 500
        net.chats[1].send(AN, "old", [BINH])
        await asyncio.sleep(0.02)
        net.chats[2].add_peer(Member(1, "Dung"))
        net.routers[1]._next_seq[PacketType.CHAT] = 0
        net.chats[1].send(AN, "new", [BINH])
        await asyncio.sleep(0.02)
        assert net.texts(BINH) == [("An", "old"), ("Dung", "new")]

    asyncio.run(scenario())


def test_text_limits_are_counted_in_bytes():
    """E1: 1190 bytes are allowed; "ế" needs 3 of them."""
    async def scenario():
        net = Network(AN, BINH)
        for bad in ("", "   ", "a" * 1191, "ế" * 397):
            with pytest.raises(ValueError):
                net.chats[1].send(AN, bad, [BINH])
        assert not net.log
        net.chats[1].send(AN, "a" * 1190, [BINH])
        await asyncio.sleep(0.02)
        assert net.texts(BINH) == [("An", "a" * 1190)]

    asyncio.run(scenario())


@pytest.mark.parametrize("payload", [b"", b"  ", b"\xff\xfe"])
def test_invalid_messages_are_ignored(payload):
    """No text and no ACK."""
    async def scenario():
        net = Network(AN, BINH)
        data = Packet(PacketType.CHAT, 1, 0, 0, payload).encode()
        net.peers[2].on_data(1, data)
        await asyncio.sleep(0.02)
        assert not net.texts(BINH) and not net.log

    asyncio.run(scenario())


def test_is_newer_seq():
    """After 65535 comes 0."""
    assert is_newer_seq(1, 0) and is_newer_seq(0, 65535)
    assert not is_newer_seq(5, 5)
    assert not is_newer_seq(4, 5) and not is_newer_seq(65535, 0)


def test_room_controller_connects_chat_to_the_room():
    """A1, E2, a departing peer, and leaving the room."""
    async def scenario():
        signaling, peers = AsyncMock(), AsyncMock()
        signaling.join_room.return_value = (
            Room("0123456789abcdef" * 2, "Team"), CHI, [AN, BINH])
        peers.connect_as_joiner.side_effect = (
            lambda room, me, member, client: PeerState(
                member, PeerStatus.CONNECTED if member == AN
                else PeerStatus.FAILED))
        controller = RoomController(signaling, peers)
        controller.on_chat_message = Mock()
        controller.on_chat_update = Mock()
        await controller.join_room(
            "0123456789abcdef" * 2, "Chi", Mock(), Mock())

        message = controller.send_chat("hi")
        assert message.waiting_for == [AN]
        assert message.not_delivered_to == [BINH]  # A1
        peers.on_data(1, Packet(PacketType.CHAT, 1, 9, 0, b"hello").encode())
        assert controller.on_chat_message.call_args.args[0].text == "hello"

        peers.on_data(1, Packet(PacketType.LEAVE, 1, 0, 0).encode())
        controller.on_chat_update.assert_called_once_with(message)
        assert message.not_delivered_to == [BINH, AN]
        with pytest.raises(NoRecipientError):
            controller.send_chat("anyone?")

        await controller.leave_room()
        with pytest.raises(RuntimeError):
            controller.send_chat("hi")

    asyncio.run(scenario())


def test_chat_over_real_udp_sockets():
    """Two PeerManagers on this computer exchange messages through ICE."""
    async def scenario():
        an, binh = PeerManager(stun_server=None), PeerManager(stun_server=None)
        offers, answers = asyncio.Queue(), asyncio.Queue()
        signaling = Mock(
            delete_answer=AsyncMock(),
            publish_offer=lambda r, a, b, desc: offers.put(desc),
            publish_answer=lambda r, a, b, desc: answers.put(desc),
            wait_for_answer=lambda r, a, b: answers.get())

        async def answer():
            return await an.accept_offer(
                "room", 1, 2, await offers.get(), signaling)

        try:
            states = await asyncio.gather(
                binh.connect_as_joiner("room", 2, AN, signaling), answer())
            assert all(s.status == PeerStatus.CONNECTED for s in states)
            received = {1: [], 2: []}
            chats = {}
            for me, other, manager in ((AN, BINH, an), (BINH, AN, binh)):
                router = PacketRouter(manager)
                router.local_id = me.sender_id
                chats[me] = ChatService(
                    router, received[me.sender_id].append, Mock())
                chats[me].add_peer(other)
            sent = [chats[AN].send(AN, "Chào Bình", [BINH]),
                    chats[BINH].send(BINH, "Chào An", [AN])]
            await asyncio.sleep(0.2)
            assert [m.text for m in received[2]] == ["Chào Bình"]
            assert [m.text for m in received[1]] == ["Chào An"]
            assert not any(m.waiting_for or m.not_delivered_to for m in sent)
        finally:
            await asyncio.gather(an.close_all(), binh.close_all())

    asyncio.run(scenario())
