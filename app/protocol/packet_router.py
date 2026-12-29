"""Packs outgoing data and delivers each incoming packet to its service.

    service  ->  PacketRouter  ->  PeerManager  ->  UDP
    service  <-  PacketRouter  <-  PeerManager  <-  UDP

The router reads only the header. It does not know what a payload means, so a
new feature (chat, audio, ...) only has to register a handler for its types.
"""
import asyncio
import time
from collections import defaultdict
from typing import Callable, Iterable
from dataclasses import replace

from app.config import SCREEN_PACING_STEP
from app.network.peer_manager import PeerManager
from app.protocol.fragments import (FragmentReassembler, SEQ_MODULO,
                                    split_into_packets)
from app.protocol.fragmentation import split
from app.protocol.packet import Packet, PacketType, current_timestamp

PacketHandler = Callable[[int, Packet], None]    # (sender_id, packet)
MessageHandler = Callable[[int, bytes], None]    # (sender_id, complete bytes)


class PacketRouter:
    """Connects the services to the raw bytes handled by PeerManager."""

    def __init__(self, peer_manager: PeerManager) -> None:
        """Start receiving data from `peer_manager`.

        Args:
            peer_manager: Sends and receives the raw bytes.
        """
        self._peer_manager = peer_manager
        self._peer_manager.on_data = self.handle_data
        self._handlers: dict[PacketType, PacketHandler] = {}
        self._message_handlers: dict[PacketType, MessageHandler] = {}
        self._reassembler = FragmentReassembler()
        self._next_seq: dict[PacketType, int] = defaultdict(int)
        self.local_id = 0  # our sender_id; set when we enter a room
        # Called for every valid packet, whatever its type.
        self.on_any_packet: Callable[[int], None] | None = None

    def register(self, kind: PacketType, handler: PacketHandler) -> None:
        """Choose the function that receives all packets of one type.

        Args:
            kind: The packet type.
            handler: Called with (sender_id, packet).
        """
        self._handlers[kind] = handler

    def register_message(
        self, kind: PacketType, handler: MessageHandler
    ) -> None:
        """Register a handler that receives complete reassembled messages.

        Args:
            kind: The packet type (for example SCREEN or VIDEO).
            handler: Called with (sender_id, complete_bytes).
        """
        self._message_handlers[kind] = handler

    def forget_peer(self, peer_id: int) -> None:
        """Drop partial fragments and last completed seq for one peer.

        Args:
            peer_id: sender_id that departed or is being reused.
        """
        self._reassembler.forget_peer(peer_id)

    def forget_all_peers(self) -> None:
        """Drop partial fragments and last completed seq for every peer."""
        self._reassembler.clear()

    def new_packet(self, kind: PacketType, payload: bytes = b"") -> Packet:
        """Create a packet with the next sequence number of its type.

        Args:
            kind: The packet type.
            payload: The data to carry.

        Returns:
            A packet that can be sent to one or more peers.
        """
        seq = self._next_seq[kind]
        self._next_seq[kind] = (seq + 1) % SEQ_MODULO  # seq has only 2 bytes
        return Packet(
            kind, self.local_id, seq, current_timestamp(), payload)

    def new_fragments(self, kind: PacketType, data: bytes) -> list[Packet]:
        """Create the packets for data that may not fit into one packet.

        All packets get the same seq and timestamp (see fragmentation.py).

        Args:
            kind: The packet type, for example VIDEO.
            data: The complete data, for example one JPEG image.

        Returns:
            One packet per fragment.

        Raises:
            ValueError: The data is empty or needs more than 255 fragments.
        """
        pieces = split(data)
        first = self.new_packet(kind, pieces[0])
        return [replace(first, payload=piece, frag_index=index,
                        frag_count=len(pieces))
                for index, piece in enumerate(pieces)]

    async def send(self, peer_id: int, packet: Packet) -> None:
        """Send one packet to one peer. Like UDP, delivery is not guaranteed.

        Args:
            peer_id: sender_id of the receiver.
            packet: The packet to send.
        """
        await self._peer_manager.send(peer_id, packet.encode())

    async def send_fragmented(
        self,
        peer_ids: Iterable[int],
        kind: PacketType,
        data: bytes,
        spread_seconds: float = 0.0,
    ) -> None:
        """Split a large message into packets and send them to several peers.

        Sending 50-100 UDP datagrams in a single burst can overflow router
        queues and drop packets. When `spread_seconds` is positive, fragments
        are sent in small groups separated by sleeps. Grouping keeps each
        sleep at roughly SCREEN_PACING_STEP because Windows timers are about
        15 ms coarse, so sleeping after every packet would overshoot badly.

        Args:
            peer_ids: Receivers' sender_ids.
            kind: Payload type for all fragments.
            data: Complete message bytes (at most 255 * 1190 bytes).
            spread_seconds: Target duration over which to spread the send.

        Raises:
            ValueError: `data` exceeds the 255-fragment limit.
        """
        targets = list(peer_ids)
        if not targets:
            return
        seq = self._next_seq[kind]
        self._next_seq[kind] = (seq + 1) % SEQ_MODULO
        packets = split_into_packets(
            kind, self.local_id, seq, current_timestamp(), data)
        encoded = [packet.encode() for packet in packets]
        count = len(encoded)

        if spread_seconds <= 0 or count <= 1:
            for datagram in encoded:
                for peer_id in targets:
                    await self._peer_manager.send(peer_id, datagram)
            return

        slot_count = min(count, max(1, int(spread_seconds / SCREEN_PACING_STEP)))
        slot_interval = spread_seconds / slot_count
        started = time.monotonic()
        for slot in range(slot_count):
            start_idx = (slot * count) // slot_count
            end_idx = ((slot + 1) * count) // slot_count
            for datagram in encoded[start_idx:end_idx]:
                for peer_id in targets:
                    await self._peer_manager.send(peer_id, datagram)
            if slot < slot_count - 1:
                delay = started + (slot + 1) * slot_interval - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)

    def handle_data(self, peer_id: int, data: bytes) -> None:
        """Decode one datagram and pass it to the right handler.

        Anything can arrive on a UDP socket, so invalid data is ignored.

        Args:
            peer_id: The peer whose connection received the data.
            data: The content of the datagram.
        """
        try:
            packet = Packet.decode(data)
        except ValueError:
            return
        if packet.sender_id != peer_id:
            return  # a peer may only speak for itself
        if self.on_any_packet:
            self.on_any_packet(peer_id)
        handler = self._handlers.get(packet.type)
        if handler:
            handler(peer_id, packet)
        message_handler = self._message_handlers.get(packet.type)
        if message_handler:
            complete = self._reassembler.add(packet)
            if complete is not None:
                message_handler(peer_id, complete)
