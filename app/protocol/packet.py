"""The team's own packet format, carried inside UDP datagrams.

Every packet starts with the same 10-byte header (inspired by RTP):

    Byte   Field         Meaning
    0      type          what the payload contains (see PacketType)
    1      sender_id     who sent it (1-5)
    2-3    seq           sequence number, counted per sender and per type
    4      frag_index    which fragment this is, starting from 0
    5      frag_count    how many fragments belong together
    6-9    timestamp     when the data was created, in milliseconds

UDP keeps the borders of each datagram, so one datagram is exactly one packet
and the header does not need a length field.
"""
import struct
import time
from dataclasses import dataclass
from enum import IntEnum

# "!" = network byte order (big-endian), B = 1 byte, H = 2 bytes, I = 4 bytes.
HEADER = struct.Struct("!BBHBBI")
MAX_PACKET_SIZE = 1200  # fits in one IP packet on practically every network
MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER.size


class PacketType(IntEnum):
    """All payload types of the protocol.

    UC3 uses PING, PONG and LEAVE. UC4 uses CHAT and ACK.
    """
    CHAT = 1
    ACK = 2
    PING = 3
    PONG = 4
    LEAVE = 5
    AUDIO = 6
    VIDEO = 7
    SCREEN = 8
    MEDIA_STATE = 9


@dataclass(frozen=True)
class Packet:
    """One packet; the attributes match the header fields above."""
    type: PacketType
    sender_id: int
    seq: int
    timestamp: int
    payload: bytes = b""
    frag_index: int = 0
    frag_count: int = 1

    def encode(self) -> bytes:
        """Convert the packet to the bytes that travel over UDP.

        Returns:
            The header followed by the payload.

        Raises:
            ValueError: The payload does not fit in one packet.
        """
        if len(self.payload) > MAX_PAYLOAD_SIZE:
            raise ValueError(f"Payload exceeds {MAX_PAYLOAD_SIZE} bytes.")
        return HEADER.pack(
            self.type, self.sender_id, self.seq, self.frag_index,
            self.frag_count, self.timestamp) + self.payload

    @classmethod
    def decode(cls, data: bytes) -> "Packet":
        """Convert received bytes back into a packet.

        Args:
            data: The content of one UDP datagram.

        Returns:
            The packet.

        Raises:
            ValueError: The data is not a valid packet.
        """
        if not HEADER.size <= len(data) <= MAX_PACKET_SIZE:
            raise ValueError("Wrong packet size.")
        kind, sender_id, seq, frag_index, frag_count, timestamp = (
            HEADER.unpack_from(data))
        # PacketType(kind) raises ValueError for an unknown type.
        return cls(PacketType(kind), sender_id, seq, timestamp,
                   data[HEADER.size:], frag_index, frag_count)


def is_newer(value: int, reference: int, bits: int) -> bool:
    """Compare two counters that start again from 0 after their maximum.

    Example with 16 bits: 2 is newer than 65534, because the way forward from
    65534 to 2 (4 steps) is shorter than the way back.

    Args:
        value: The seq or timestamp to check.
        reference: The seq or timestamp to compare with.
        bits: Size of the header field: 16 for seq, 32 for timestamp.

    Returns:
        True if `value` comes after `reference`; False if equal or older.
    """
    return 0 < (value - reference) % 2**bits < 2**(bits - 1)


def is_newer_seq(seq: int, previous: int) -> bool:
    """Tell whether `seq` was created after `previous`.

    seq has only 2 bytes: after 65535 it starts again at 0, so a simple
    `seq > previous` would be wrong at that moment. Think of a clock face:
    we count the steps forward from `previous` to `seq`. Less than half a
    turn means that `seq` is newer; otherwise it is older.

    Args:
        seq: Sequence number of the packet that has just arrived.
        previous: Sequence number to compare it with.

    Returns:
        True if `seq` is newer, False if it is equal or older.
    """
    return 0 < (seq - previous) % 2**16 < 2**15


def current_timestamp() -> int:
    """Return the current time in milliseconds, cut to the 4-byte field."""
    return int(time.time() * 1000) % 2**32
