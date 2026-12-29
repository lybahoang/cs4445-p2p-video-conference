"""Plain data objects shared by all layers."""
from dataclasses import dataclass, field
from datetime import datetime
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
    """What one peer must tell the other before they can connect directly.

    It is called an "offer" when the joiner sends it and an "answer" when the
    existing participant replies. The content has the same form in both cases.

    Attributes:
        ufrag: Short random user name of this ICE connection.
        password: Used to verify that a check really comes from this peer.
        candidates: Addresses where the peer may be reachable, one text line
            each: "<foundation> 1 udp <priority> <ip> <port> typ <type>".
    """
    ufrag: str
    password: str
    candidates: list[str] = field(default_factory=list)
    nat_type: str = "unknown"  # NAT type of the sender


@dataclass(frozen=True)
class PeerState:
    """Connection to one remote peer, as shown in the participant list.

    Attributes:
        member: The remote peer.
        status: Connecting, connected or failed.
        reason: Why the connection failed; empty otherwise.
        candidate_type: How the peer was reached (host, srflx or prflx);
            empty unless connected.
    """
    member: Member
    status: PeerStatus
    reason: str = ""
    candidate_type: str = ""


@dataclass(eq=False)
class ChatMessage:
    """One chat message, sent by us or by another participant (UC4).

    Unlike the other classes it is not frozen: ChatService updates the two
    lists while the message is being delivered. A received message leaves
    them empty. eq=False: two messages with the same text are different.

    Attributes:
        sender: Who wrote the message.
        text: The message.
        time: When it was sent or received, by the clock of this computer.
            The clocks of two computers may differ, so the sender's time is
            not used.
        waiting_for: Peers that have not acknowledged the message yet.
        not_delivered_to: Peers that probably did not get the message.
    """
    sender: Member
    text: str
    time: datetime = field(default_factory=datetime.now)
    waiting_for: list[Member] = field(default_factory=list)
    not_delivered_to: list[Member] = field(default_factory=list)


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


@dataclass(frozen=True)
class MonitorInfo:
    """One physical monitor offered by the screen picker (never monitors[0])."""
    index: int
    width: int
    height: int
    left: int = 0
    top: int = 0

    @property
    def label(self) -> str:
        """Human-readable name shown in the monitor selection dialog."""
        return f"Monitor {self.index} ({self.width} x {self.height})"


@dataclass(frozen=True)
class ScreenFrame:
    """A decoded remote screen image in packed 24-bit RGB byte order."""
    width: int
    height: int
    rgb_bytes: bytes
    local_nat_type: str = "unknown"
    remote_nat_type: str = "unknown"
