"""Splits large data into packets and puts the pieces together again.

One JPEG image is much larger than one packet (1200 bytes), so it travels as
several fragments. All fragments of an image have the same seq; frag_index
tells their position and frag_count how many there are.

Lost fragments are not sent again: a late image is useless in a live video.
If one fragment is missing, the whole image is dropped ("Bỏ cả khung").

CameraService uses this module, and ScreenService can use it in the same way.
"""
from app.protocol.packet import MAX_PAYLOAD_SIZE, Packet, is_newer

MAX_FRAGMENTS = 255  # frag_count has only 1 byte
MAX_DATA_SIZE = MAX_FRAGMENTS * MAX_PAYLOAD_SIZE  # about 300 KB
MAX_UNFINISHED = 3   # images per peer that may be incomplete at one time


def split(data: bytes) -> list[bytes]:
    """Cut data into pieces that each fit in one packet.

    Args:
        data: For example one JPEG image.

    Returns:
        The pieces in order.

    Raises:
        ValueError: The data is empty or needs more than 255 fragments.
    """
    if not 1 <= len(data) <= MAX_DATA_SIZE:
        raise ValueError(f"Data must have 1 to {MAX_DATA_SIZE} bytes.")
    return [data[i:i + MAX_PAYLOAD_SIZE]
            for i in range(0, len(data), MAX_PAYLOAD_SIZE)]


class Reassembler:
    """Rebuilds the images of ONE peer and ONE packet type."""

    def __init__(self) -> None:
        """Start without any fragments."""
        self._unfinished: dict[int, dict[int, bytes]] = {}  # seq -> pieces
        self._last_seq: int | None = None  # newest image that was completed
        self.completed = 0  # number of images that were put together
        self.dropped = 0    # number of images that we missed

    def add(self, packet: Packet) -> bytes | None:
        """Store one fragment.

        Fragments may arrive in any order. An image older than the last
        completed one is ignored, so the video never jumps back in time.

        Args:
            packet: The packet that carries the fragment.

        Returns:
            The complete data if this was the last missing piece, else None.
        """
        if packet.frag_index >= packet.frag_count:
            return None  # invalid header
        seq = packet.seq
        if self._last_seq is not None and not is_newer(seq, self._last_seq, 16):
            return None
        pieces = self._unfinished.setdefault(seq, {})
        pieces[packet.frag_index] = packet.payload
        if len(pieces) < packet.frag_count:
            if len(self._unfinished) > MAX_UNFINISHED:
                # Dicts keep insertion order: give up on the first one.
                del self._unfinished[next(iter(self._unfinished))]
            return None

        if self._last_seq is not None:
            # Every number that was skipped is an image we did not get.
            self.dropped += (seq - self._last_seq - 1) % 2**16
        self.completed += 1
        self._last_seq = seq
        self._unfinished = {
            s: p for s, p in self._unfinished.items() if is_newer(s, seq, 16)}
        return b"".join(pieces[i] for i in sorted(pieces))
