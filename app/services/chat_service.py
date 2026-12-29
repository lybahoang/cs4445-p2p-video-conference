"""Sends and receives chat messages directly between peers (UC4).

UDP may lose a packet, deliver it twice or change the order of packets. That
is acceptable for audio and video, but a chat message must arrive. This
service therefore adds a small part of what TCP does:

* Acknowledgement: the receiver answers every CHAT packet with an ACK packet
  that has the same sequence number (seq).
* Retransmission: if no ACK arrives in time, the same CHAT is sent again.
* Duplicate detection: a repeated seq is acknowledged, but not shown again.
* Order: a peer gets the next message only after the previous one is finished.
  This method is called "stop-and-wait".

        sender                          receiver
          |---- CHAT seq=7 ----------------->|  show the message
          |            X (lost) <-- ACK 7 ---|
          |  no ACK in time                  |
          |---- CHAT seq=7 ----------------->|  duplicate: do not show it
          |<--------------------- ACK 7 -----|
          |  delivered                       |

Why not simply use TCP? Hole punching with ICE gives us one UDP path to each
peer, and all packet types of our protocol share it.
"""
import asyncio
from collections import deque
from dataclasses import dataclass, field
from typing import Callable

from app.config import (CHAT_ACK_TIMEOUT, CHAT_MAX_ACK_TIMEOUT,
                        CHAT_MAX_ATTEMPTS)
from app.models import ChatMessage, Member
from app.protocol.packet import (MAX_PAYLOAD_SIZE, Packet, PacketType,
                                 current_timestamp, is_newer_seq)
from app.protocol.packet_router import PacketRouter

ChatCallback = Callable[[ChatMessage], None]


class NoRecipientError(Exception):
    """Nobody is connected, so a message cannot be sent (UC4 E2)."""


@dataclass(eq=False)
class _PeerLink:
    """What we must remember about the chat with one connected peer.

    Attributes:
        member: The peer.
        pending: Messages this peer has not acknowledged yet, oldest first.
            Only the first one is being sent; the others wait for their turn.
        acked: Set when the ACK for the first pending message arrives.
        worker: Task that sends the pending messages; None if there are none.
        last_seq: seq of the newest message received from this peer.
    """
    member: Member
    pending: deque[tuple[ChatMessage, Packet]] = field(default_factory=deque)
    acked: asyncio.Event = field(default_factory=asyncio.Event)
    worker: asyncio.Task | None = None
    last_seq: int | None = None


class ChatService:
    """Delivers chat messages reliably on top of unreliable UDP packets."""

    def __init__(
        self,
        router: PacketRouter,
        on_message: ChatCallback,
        on_delivery_change: ChatCallback,
    ) -> None:
        """Register for the packets that this service handles.

        Args:
            router: Used to send and receive packets.
            on_message: Called once for each message from another peer.
            on_delivery_change: Called with one of our own messages when a
                peer has received it, or when we gave up on that peer.
        """
        self._router = router
        self._on_message = on_message
        self._on_delivery_change = on_delivery_change
        self._links: dict[int, _PeerLink] = {}  # by sender_id
        self._ack_tasks: set[asyncio.Task] = set()
        router.register(PacketType.CHAT, self._handle_chat)
        router.register(PacketType.ACK, self._handle_ack)

    def add_peer(self, member: Member) -> None:
        """Start chatting with a peer that has just been connected.

        Args:
            member: The peer.
        """
        # A sender_id can be reused by another person. Start with a new link,
        # so that their first seq is not compared with that of the old owner.
        self.remove_peer(member.sender_id)
        self._links[member.sender_id] = _PeerLink(member)

    def remove_peer(self, peer_id: int) -> None:
        """Forget a peer that left. Does nothing if it is unknown.

        Messages it has not acknowledged are reported as not delivered (E4).

        Args:
            peer_id: sender_id of the peer.
        """
        link = self._links.pop(peer_id, None)
        if not link:
            return
        if link.worker:
            link.worker.cancel()
        while link.pending:
            self._finish_first(link, delivered=False)

    def stop(self) -> None:
        """Stop all sending because we are leaving the room (UC3 step 4)."""
        for link in self._links.values():
            if link.worker:
                link.worker.cancel()
        self._links.clear()

    def send(
        self, sender: Member, text: str, others: list[Member]
    ) -> ChatMessage:
        """Send a message to everyone who is connected (UC4 steps 2-4).

        The method returns at once. Background tasks do the sending and report
        the progress through on_delivery_change.

        Args:
            sender: Ourselves.
            text: The message typed by the user.
            others: All other participants. Those without a connection are
                marked as "not delivered" immediately (A1).

        Returns:
            The message, to be shown in our own chat.

        Raises:
            ValueError: The text is empty or too long (E1).
            NoRecipientError: No participant is connected (E2).
        """
        text = text.strip()
        if not text:
            raise ValueError("Type a message first.")
        # Only bytes can be sent, so the limit is in bytes, not characters.
        # In UTF-8, "a" needs 1 byte, but "ế" needs 3 and an emoji needs 4.
        payload = text.encode("utf-8")
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise ValueError(
                f"The message is too long: {len(payload)} of "
                f"{MAX_PAYLOAD_SIZE} bytes.")
        if not self._links:
            raise NoRecipientError("Nobody is connected to you yet.")

        message = ChatMessage(
            sender, text,
            waiting_for=[link.member for link in self._links.values()],
            not_delivered_to=[
                m for m in others if m.sender_id not in self._links])
        # One packet for all peers, and for all attempts: the same seq tells
        # the receiver that a repeated packet is the same message.
        packet = self._router.new_packet(PacketType.CHAT, payload)
        for link in self._links.values():
            link.pending.append((message, packet))
            if not link.worker:
                link.worker = asyncio.create_task(self._send_pending(link))
        return message

    async def _send_pending(self, link: _PeerLink) -> None:
        """Send all pending messages of one peer, one after the other.

        Each peer has its own task, so a slow peer does not delay the others.

        Args:
            link: The chat with the peer.
        """
        while link.pending:
            _message, packet = link.pending[0]
            if not await self._send_until_acked(link, packet):
                self._finish_first(link, delivered=False)
        link.worker = None

    async def _send_until_acked(self, link: _PeerLink, packet: Packet) -> bool:
        """Send one packet again and again until its ACK arrives (E3).

        The waiting time doubles after each attempt, up to a maximum. If the
        network is overloaded, sending more slowly gives it time to recover.
        This is called "exponential backoff"; TCP does the same.

        Args:
            link: The chat with the peer.
            packet: The CHAT packet.

        Returns:
            True if the peer acknowledged the packet. False means that we do
            not know: perhaps the CHAT was lost, perhaps only its ACKs.
        """
        link.acked.clear()
        wait = CHAT_ACK_TIMEOUT
        for _attempt in range(CHAT_MAX_ATTEMPTS):
            await self._router.send(link.member.sender_id, packet)
            try:
                async with asyncio.timeout(wait):
                    await link.acked.wait()
            except TimeoutError:
                pass
            if link.acked.is_set():
                return True
            wait = min(wait * 2, CHAT_MAX_ACK_TIMEOUT)
        return False

    def _finish_first(self, link: _PeerLink, delivered: bool) -> None:
        """Remove the first pending message of a peer and report the result.

        Args:
            link: The chat with the peer.
            delivered: True if the peer acknowledged the message.
        """
        message, _packet = link.pending.popleft()
        message.waiting_for.remove(link.member)
        if not delivered:
            message.not_delivered_to.append(link.member)
        self._on_delivery_change(message)

    def _handle_chat(self, peer_id: int, packet: Packet) -> None:
        """Acknowledge a message and show it if it is new (UC4 steps 5-6).

        Args:
            peer_id: sender_id of the peer.
            packet: The received CHAT packet.
        """
        link = self._links.get(peer_id)
        if not link:
            return  # not ready yet; without an ACK the peer will try again
        try:
            text = packet.payload.decode("utf-8")
        except UnicodeDecodeError:
            return  # not sent by our application
        if not text.strip() or packet.frag_count != 1:
            return

        # Always send the ACK, even for a duplicate: the peer repeats a
        # message because our previous ACK did not reach it.
        ack = Packet(PacketType.ACK, self._router.local_id, packet.seq,
                     current_timestamp())
        # Handlers cannot wait, so a small background task sends the reply.
        # The set keeps a reference until the task has finished.
        task = asyncio.create_task(self._router.send(peer_id, ack))
        self._ack_tasks.add(task)
        task.add_done_callback(self._ack_tasks.discard)

        # The peer sends its messages one by one, so remembering the newest
        # seq is enough to recognise every duplicate.
        if link.last_seq is not None and not is_newer_seq(
                packet.seq, link.last_seq):
            return
        link.last_seq = packet.seq
        self._on_message(ChatMessage(link.member, text))

    def _handle_ack(self, peer_id: int, packet: Packet) -> None:
        """Mark a message as delivered to one peer (UC4 step 7).

        Args:
            peer_id: sender_id of the peer.
            packet: The received ACK packet.
        """
        link = self._links.get(peer_id)
        if not link or not link.pending:
            return
        _message, sent = link.pending[0]
        if packet.seq == sent.seq:  # otherwise a late ACK for an old message
            self._finish_first(link, delivered=True)
            link.acked.set()  # wakes up _send_until_acked()
