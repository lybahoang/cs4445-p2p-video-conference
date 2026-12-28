"""Plain data objects shared by all layers."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Member:
    """One person in a room. `sender_id` (1-5) also goes in packet headers."""
    sender_id: int
    name: str


@dataclass(frozen=True)
class Room:
    """A meeting room. Only `room_id` is unique; titles may repeat (BR1)."""
    room_id: str
    title: str
