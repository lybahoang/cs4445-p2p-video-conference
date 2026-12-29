"""Tests for PeerManager. No Internet is needed."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from app.models import Member, PeerStatus
from app.network.peer_manager import PeerManager


def pair(selected: bool, remote_type: str) -> SimpleNamespace:
    """Build the part of aioice's CandidatePairStats that we read."""
    return SimpleNamespace(
        selected=selected, remote_candidate=SimpleNamespace(type=remote_type))


def test_candidate_type_comes_from_the_selected_pair():
    """A LAN connection is reported as host even if srflx was gathered."""
    conn = Mock()
    conn.get_statistics.return_value = [pair(False, "srflx"), pair(True, "host")]
    assert PeerManager._selected_candidate_type(conn) == "host"


def test_timeout_is_reported_as_a_failed_peer():
    """A2: a peer that never answers is marked failed; nothing is raised."""
    signaling = AsyncMock()
    signaling.wait_for_answer.side_effect = asyncio.TimeoutError()
    manager = PeerManager(stun_server=None)
    state = asyncio.run(manager.connect_as_joiner(
        "room", 2, Member(1, "An"), signaling))
    assert state.status == PeerStatus.FAILED
    assert state.reason == "ICE connection timed out"
