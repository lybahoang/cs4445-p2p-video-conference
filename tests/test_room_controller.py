"""Tests for UC-01 using a fake SignalingClient, so no Internet is needed."""
import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.room.room_controller import RoomController
from app.signaling.signaling_client import SignalingError


def make_controller():
    """Return (controller, fake signaling client)."""
    signaling = AsyncMock()
    signaling.generate_room_id = Mock(side_effect=["id-1", "id-2"])
    return RoomController(signaling), signaling


def test_creator_gets_sender_id_1():
    """Main flow: the room is written and the creator is member 1."""
    controller, signaling = make_controller()
    room = asyncio.run(controller.create_room(" Team ", "An", Mock()))
    assert (room.room_id, room.title) == ("id-1", "Team")
    assert controller.local_member.sender_id == 1
    signaling.create_room.assert_awaited_once()


def test_empty_title_writes_nothing():
    """A1: invalid input never reaches Firebase."""
    controller, signaling = make_controller()
    with pytest.raises(ValueError):
        asyncio.run(controller.create_room("   ", "An", Mock()))
    signaling.create_room.assert_not_awaited()


def test_failure_cleans_up_and_allows_retry():
    """E1: the partial room is deleted and the user can try again."""
    controller, signaling = make_controller()
    signaling.subscribe_members.side_effect = [SignalingError(), None]
    with pytest.raises(SignalingError):
        asyncio.run(controller.create_room("Team", "An", Mock()))
    signaling.delete_room.assert_awaited_once_with("id-1")
    room = asyncio.run(controller.create_room("Team", "An", Mock()))
    assert room.room_id == "id-2"
