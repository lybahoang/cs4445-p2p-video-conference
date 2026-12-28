"""Tests for SignalingClient's offer listener with a fake event stream."""
import asyncio
from unittest.mock import AsyncMock, Mock

from app.signaling.signaling_client import SignalingClient


class FakeStream:
    """Stands in for a Firebase stream that reports `count` changes."""

    def __init__(self, count: int) -> None:
        self.content = self._lines(count)
        self.close = Mock()

    @staticmethod
    async def _lines(count: int):
        for _ in range(count):
            yield b"event: put\n"


def test_reused_sender_id_gets_a_new_answer():
    """A repeated offer is ignored; a new one with the same ID is not."""
    def signals(ufrag):
        return {"m2": {"offer": {"ufrag": ufrag, "password": "p"}}}

    client = SignalingClient("https://example.invalid")
    # Same offer twice, then the member leaves, then ID 2 is reused.
    client._request = AsyncMock(
        side_effect=[signals("old"), signals("old"), None, signals("new")])
    on_offer = Mock()
    asyncio.run(client._listen_offers(FakeStream(4), "room", 1, on_offer))
    assert [(c.args[0], c.args[1].ufrag) for c in on_offer.call_args_list] == [
        (2, "old"), (2, "new")]
