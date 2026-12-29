"""Splits large messages into UDP-sized packets and rebuilds them on arrival.

Why fragmentation is needed:
    Every UDP packet is capped at 1200 bytes so it fits inside a single IP
    packet (MTU) on almost every network. After the 10-byte header, only 1190
    bytes remain for payload. A single JPEG screenshot is typically 50-100 KB,
    so it must be cut into many fragments carrying the same `seq` and
    `timestamp`, numbered by `frag_index` out of `frag_count`.

Why UDP loss is accepted here:
    For live screen sharing and camera video, a new image is worth more than
    an old one. Waiting to retransmit a missing fragment would freeze the
    stream on stale frames. As soon as any fragment of a newer `seq` arrives,
    the unfinished older message is dropped.

Why sequence numbers need wraparound math:
    `seq` is a 16-bit unsigned integer (0-65535), so it wraps back to 0 after
    65535. Plain `a > b` fails across that wrap (0 would look older than
    65535). Using modular distance treats `a` as newer than `b` when `a` sits
    in the next half of the 65536-value ring ahead of `b`.

This module knows nothing about JPEG or images, so VIDEO can reuse it directly.
"""
from dataclasses import dataclass, field

from app.protocol.packet import MAX_PAYLOAD_SIZE, Packet, PacketType

SEQ_MODULO = 2**16
SEQ_HALF = SEQ_MODULO // 2
MAX_FRAGMENTS = 255  # frag_count is a single unsigned byte
MAX_MESSAGE_SIZE = MAX_FRAGMENTS * MAX_PAYLOAD_SIZE  # 303,450 bytes


def is_newer_seq(candidate: int, reference: int) -> bool:
    """Compare two 16-bit sequence numbers while handling wraparound.

    Args:
        candidate: The sequence number being tested.
        reference: The sequence number to compare against.

    Returns:
        True if `candidate` is strictly ahead of `reference` in the 16-bit
        ring (distance in 1..32767). Equal numbers return False.
    """
    return 0 < (candidate - reference) % SEQ_MODULO < SEQ_HALF


def split_into_packets(
    kind: PacketType,
    sender_id: int,
    seq: int,
    timestamp: int,
    data: bytes,
) -> list[Packet]:
    """Split a byte message into packets that fit within MAX_PACKET_SIZE.

    All returned packets share the same `kind`, `sender_id`, `seq`,
    `timestamp`, and `frag_count`, with `frag_index` counting from 0.

    Args:
        kind: Payload type for every fragment.
        sender_id: Local sender_id (1-5).
        seq: Sequence number shared by all fragments of this message.
        timestamp: Creation timestamp in milliseconds (32-bit unsigned).
        data: Complete message bytes to split.

    Returns:
        Ordered list of 1 to 255 Packet objects.

    Raises:
        ValueError: `data` exceeds MAX_MESSAGE_SIZE (needs > 255 fragments).
    """
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError(
            f"Message size {len(data)} exceeds {MAX_MESSAGE_SIZE} bytes "
            f"({MAX_FRAGMENTS} fragments max)."
        )
    if not data:
        return [
            Packet(kind, sender_id, seq, timestamp, b"",
                   frag_index=0, frag_count=1)
        ]
    chunks = [
        data[offset:offset + MAX_PAYLOAD_SIZE]
        for offset in range(0, len(data), MAX_PAYLOAD_SIZE)
    ]
    count = len(chunks)
    return [
        Packet(kind, sender_id, seq, timestamp, chunk,
               frag_index=index, frag_count=count)
        for index, chunk in enumerate(chunks)
    ]


@dataclass
class _StreamState:
    """Reassembly buffer for one (sender_id, PacketType) stream."""
    last_completed_seq: int | None = None
    current_seq: int | None = None
    expected_count: int = 0
    parts: dict[int, bytes] = field(default_factory=dict)


class FragmentReassembler:
    """Collects UDP fragments per peer and packet type into whole messages.

    Duplicates, malformed fragment headers, and late fragments from older
    messages are silently ignored so untrusted network input cannot corrupt
    state or replace newer data with older data.
    """

    def __init__(self) -> None:
        """Start with no partial messages or completed sequence history."""
        self._streams: dict[tuple[int, PacketType], _StreamState] = {}

    def add(self, packet: Packet) -> bytes | None:
        """Accept one incoming fragment and return the message when complete.

        Args:
            packet: Decoded packet whose sender_id has already been verified.

        Returns:
            The complete reassembled bytes when the last missing fragment
            arrives, or None if the fragment was ignored or more are needed.
        """
        if not 1 <= packet.frag_count <= MAX_FRAGMENTS:
            return None
        if not 0 <= packet.frag_index < packet.frag_count:
            return None

        key = (packet.sender_id, packet.type)
        state = self._streams.get(key)
        if state is None:
            state = _StreamState()
            self._streams[key] = state

        # Once a sequence number has completed, never accept it or an older
        # one again, even if late fragments trickle in over UDP.
        if (state.last_completed_seq is not None
                and not is_newer_seq(packet.seq, state.last_completed_seq)):
            return None

        if state.current_seq is None:
            state.current_seq = packet.seq
            state.expected_count = packet.frag_count
        elif packet.seq == state.current_seq:
            if packet.frag_count != state.expected_count:
                return None
            if packet.frag_index in state.parts:
                return None
        elif is_newer_seq(packet.seq, state.current_seq):
            # Drop the unfinished older message rather than stalling for a
            # lost UDP fragment.
            state.current_seq = packet.seq
            state.expected_count = packet.frag_count
            state.parts.clear()
        else:
            return None

        state.parts[packet.frag_index] = packet.payload
        if len(state.parts) < state.expected_count:
            return None

        message = b"".join(
            state.parts[index] for index in range(state.expected_count)
        )
        state.last_completed_seq = state.current_seq
        state.current_seq = None
        state.expected_count = 0
        state.parts.clear()
        return message

    def forget_peer(self, sender_id: int) -> None:
        """Drop all fragments and last seq numbers belonging to a peer.

        Must be called when a peer leaves or before a new peer reuses the same
        sender_id, because the new owner starts its own sequence numbers.

        Args:
            sender_id: sender_id of the peer to forget.
        """
        keys = [key for key in self._streams if key[0] == sender_id]
        for key in keys:
            del self._streams[key]

    def clear(self) -> None:
        """Drop all reassembly state and sequence history for every peer."""
        self._streams.clear()
