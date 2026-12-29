"""Tests for SignalingClient with fake Firebase replies."""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.models import Member
from app.signaling.signaling_client import (RoomFullError, RoomNotFoundError,
                                            SignalingClient)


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


def make_joining_client(*member_lists):
    """Return a client that reads each of `member_lists` in turn."""
    client = SignalingClient("https://example.invalid")
    client._request = AsyncMock(return_value="Team")  # the room title
    client._request_with_etag = AsyncMock(side_effect=[
        (members, f"etag-{i}") for i, members in enumerate(member_lists)])
    client._conditional_put = AsyncMock(return_value=200)
    return client


def test_join_retries_when_another_user_registers_first():
    """Steps 5-7: after a 412 the list is read again and a new ID chosen."""
    client = make_joining_client(
        {"m1": {"name": "An"}},
        {"m1": {"name": "An"}, "m2": {"name": "Binh"}})
    client._conditional_put.side_effect = [412, 200]
    _, me, existing = asyncio.run(client.join_room("room", "Chi"))
    assert me == Member(3, "Chi")
    assert existing == [Member(1, "An"), Member(2, "Binh")]


def test_join_takes_the_lowest_free_sender_id():
    """BR3: the ID of a member who left is used again."""
    client = make_joining_client({"m1": {"name": "An"}, "m3": {"name": "Chi"}})
    _, me, _ = asyncio.run(client.join_room("room", "Binh"))
    assert me.sender_id == 2


def test_join_full_or_missing_room_writes_nothing():
    """E2/E3: the user is not registered."""
    full = make_joining_client({f"m{i}": {"name": "x"} for i in range(1, 6)})
    with pytest.raises(RoomFullError):
        asyncio.run(full.join_room("room", "Chi"))
    full._conditional_put.assert_not_awaited()

    missing = make_joining_client()
    missing._request.return_value = None
    with pytest.raises(RoomNotFoundError):
        asyncio.run(missing.join_room("room", "Chi"))
    missing._conditional_put.assert_not_awaited()
