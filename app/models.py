"""Plain data objects shared by all layers."""
from dataclasses import dataclass, field
from enum import Enum


class PeerStatus(str, Enum):
    """Connection status for a remote participant."""
    CONNECTING = "connecting"
    CONNECTED = "connected"
    FAILED = "failed"


@dataclass(frozen=True)
class Member:
    """One person in a room. `sender_id` (1-5) also goes in packet headers."""
    sender_id: int
    name: str


@dataclass(frozen=True)
class Room:
    """A meeting room. Only `room_id` is unique; titles may repeat (BR2)."""
    room_id: str
    title: str


@dataclass(frozen=True)
class SignalDescription:
    """ICE credentials and SDP candidates exchanged through Firebase."""
    ufrag: str
    password: str
    candidates: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class PeerState:
    """UI-facing state for one remote peer connection."""
    member: Member
    status: PeerStatus
    reason: str = ""
    candidate_type: str = ""


@dataclass(frozen=True)
class ConnectionMetric:
    """Record of one peer connection attempt, exported to CSV on close."""
    timestamp: str
    room_id: str
    local_sender_id: int
    remote_sender_id: int
    connection_time_ms: float
    result: str
    failure_reason: str
    candidate_type: str
