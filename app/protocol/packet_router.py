"""Packs outgoing data and delivers each incoming packet to its service.

    service  ->  PacketRouter  ->  PeerManager  ->  UDP
    service  <-  PacketRouter  <-  PeerManager  <-  UDP

The router reads only the header. It does not know what a payload means, so a
new feature (chat, audio, ...) only has to register a handler for its types.
"""
from collections import defaultdict
from dataclasses import replace
from typing import Callable

from app.network.peer_manager import PeerManager
from app.protocol.fragmentation import split
from app.protocol.packet import Packet, PacketType, current_timestamp

PacketHandler = Callable[[int, Packet], None]  # (sender_id, packet)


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

    def new_packet(self, kind: PacketType, payload: bytes = b"") -> Packet:
        """Create a packet with the next sequence number of its type.

        Args:
            kind: The packet type.
            payload: The data to carry.

        Returns:
            A packet that can be sent to one or more peers.
        """
        seq = self._next_seq[kind]
        self._next_seq[kind] = (seq + 1) % 2**16  # seq has only 2 bytes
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
