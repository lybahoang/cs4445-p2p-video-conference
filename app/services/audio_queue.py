"""The queue for one person's voice (UC5 step 5).

Each person sends us 50 small pieces of sound per second, 20 ms each. The
Internet doesn't deliver them evenly: some are early, some are late and some
never arrive. So we don't play a piece as soon as it comes in. We wait until 3
pieces (60 ms) are in the queue, then we play one every 20 ms:

    network -> [ 9 ][ 8 ][ 7 ] -> speaker

If piece 8 is a little late, it still has time to get its place. If it misses
its turn, we play 20 ms of silence and go on with piece 9 (E3). We don't ask
for piece 8 again, it would be too old to play.
"""
from app.config import AUDIO_MAX_PIECES, AUDIO_WAIT_PIECES
from app.protocol.packet import Packet, is_newer


class AudioQueue:
    """Keeps the pieces of ONE person in order until it is their turn."""

    def __init__(self) -> None:
        """Start with an empty queue."""
        self._pieces: dict[int, bytes] = {}  # seq -> 20 ms of sound
        self._next_seq: int | None = None    # the piece whose turn is next
        self._playing = False                # False until 3 pieces are here
        # we count these for the report
        self.played = 0
        self.missed = 0  # its turn is over and we did not play it
        self.late = 0    # it came too late, or we skipped it to catch up

    @property
    def lost(self) -> int:
        """How many pieces never arrived at all."""
        return max(0, self.missed - self.late)

    def add(self, packet: Packet) -> None:
        """Put one piece into the queue.

        Args:
            packet: An AUDIO packet. Its seq is its place in the queue.
        """
        if self._next_seq is None:
            self._next_seq = packet.seq  # the first piece we ever get
        if is_newer(self._next_seq, packet.seq, 16):
            self.late += 1  # its turn is over -> throw it away
            return
        self._pieces[packet.seq] = packet.payload
        if len(self._pieces) > AUDIO_MAX_PIECES:
            self._catch_up()

    def take(self) -> bytes | None:
        """Give the next piece. The speaker asks for one every 20 ms.

        Returns:
            20 ms of sound, or None if there is nothing to play.
        """
        if not self._playing:
            if len(self._pieces) < AUDIO_WAIT_PIECES:
                return None  # not enough pieces yet
            self._catch_up()
            self._playing = True
        if not self._pieces:
            # queue is empty: the mic is off or the network has stopped
            # -> wait for 3 pieces again before we go on
            self._playing = False
            return None
        piece = self._next_piece()
        if piece is None:
            self.missed += 1
        else:
            self.played += 1
        return piece

    def _next_piece(self) -> bytes | None:
        """Take the piece whose turn it is and move on to the next number.

        Returns:
            The piece, or None if it is not here.
        """
        piece = self._pieces.pop(self._next_seq, None)
        self._next_seq = (self._next_seq + 1) % 2**16  # after 65535 comes 0
        return piece

    def _catch_up(self) -> None:
        """Skip old sound until only the 3 newest pieces are left.

        After a pause in the network, many pieces arrive at once. If we played
        them all, we would hear this person late for the rest of the call.
        """
        while (len(self._pieces) > AUDIO_WAIT_PIECES
               or self._next_seq not in self._pieces):
            # a skipped piece counts as missed & late, so it is not "lost"
            if self._next_piece() is not None:
                self.late += 1
            self.missed += 1
