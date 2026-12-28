"""Room rules and use case logic. It knows nothing about widgets or HTTP."""
import asyncio
import re
from typing import Callable

from app.config import MAX_NAME_LENGTH, MAX_TITLE_LENGTH, ROOM_ID_PATTERN
from app.models import (Member, PeerState, PeerStatus, Room,
                        SignalDescription)
from app.network.peer_manager import PeerManager
from app.signaling.signaling_client import (MembersCallback, SignalingClient,
                                            SignalingError)

PeersCallback = Callable[[list[PeerState]], None]


class AllConnectionsFailedError(Exception):
    """All peer connection attempts failed when joining a room (E5)."""

    def __init__(self, states: list[PeerState]) -> None:
        self.states = states
        reasons = "; ".join(
            f"{s.member.name}: {s.reason}" for s in states
        ) or "No existing participants responded."
        super().__init__(f"All connections failed ({reasons}).")


class RoomController:
    """Coordinates room actions for UC1 (Create) and UC2 (Join)."""

    def __init__(
        self, signaling: SignalingClient, peer_manager: PeerManager
    ) -> None:
        """Receive signaling and peer manager (injectable for testing)."""
        self._signaling = signaling
        self._peer_manager = peer_manager
        self._busy = False
        self.room: Room | None = None
        self.local_member: Member | None = None
        self._members: dict[int, Member] = {}
        self._peer_states: dict[int, PeerState] = {}
        self._on_peers_change: PeersCallback | None = None
        self._offer_tasks: dict[int, asyncio.Task] = {}  # by sender_id
        self._close_tasks: set[asyncio.Task] = set()

    async def create_room(
        self,
        title: str,
        name: str,
        on_members_change: MembersCallback,
        on_peers_change: PeersCallback | None = None,
    ) -> Room:
        """Run use case UC-01: Create Meeting Room."""
        if self._busy:
            raise RuntimeError("You are already creating or in a room.")
        title = self._validate(title, "Room title", MAX_TITLE_LENGTH)
        name = self._validate(name, "Display name", MAX_NAME_LENGTH)

        self._busy = True
        self._on_peers_change = on_peers_change
        room = Room(self._signaling.generate_room_id(), title)
        creator = Member(sender_id=1, name=name)
        try:
            await self._signaling.create_room(room, creator)
            await self._signaling.subscribe_members(
                room.room_id,
                lambda members: self._handle_members_change(
                    members, on_members_change))
            await self._signaling.subscribe_offers(
                room.room_id, creator.sender_id, self._handle_incoming_offer)
        except SignalingError:
            self._busy = False
            try:
                await self._signaling.delete_room(room.room_id)
            except SignalingError:
                pass
            raise
        self.room, self.local_member = room, creator
        self._members = {creator.sender_id: creator}
        return room

    async def join_room(
        self,
        room_id: str,
        name: str,
        on_members_change: MembersCallback,
        on_peers_change: PeersCallback,
    ) -> tuple[Room, list[PeerState]]:
        """Run use case UC2: Join a Meeting.

        Raises:
            ValueError: empty or malformed Room ID / display name (E1).
            RoomNotFoundError: room does not exist (E2).
            RoomFullError: room already has 5 participants (E3).
            SignalingError: Firebase unreachable during steps 5-9 (E4).
            AllConnectionsFailedError: every ICE attempt failed (E5).
        """
        if self._busy:
            raise RuntimeError("You are already creating or in a room.")
        room_id = self._validate_room_id(room_id)
        name = self._validate(name, "Display name", MAX_NAME_LENGTH)

        self._busy = True
        self._on_peers_change = on_peers_change
        registered_room: Room | None = None
        local_member: Member | None = None
        existing_ids: list[int] = []

        try:
            registered_room, local_member, existing = (
                await self._signaling.join_room(room_id, name))
            existing_ids = [m.sender_id for m in existing]

            # Connect to every existing participant concurrently.
            states = await asyncio.gather(*(
                self._peer_manager.connect_as_joiner(
                    registered_room.room_id,
                    local_member.sender_id,
                    peer,
                    self._signaling,
                )
                for peer in existing
            ))

            # E5: fail if zero peer connections succeeded.
            if not any(s.status == PeerStatus.CONNECTED for s in states):
                await self._cleanup_join_failure(
                    registered_room.room_id,
                    local_member.sender_id,
                    existing_ids,
                )
                self._busy = False
                raise AllConnectionsFailedError(list(states))

            self.room = registered_room
            self.local_member = local_member
            self._members = {
                m.sender_id: m for m in [*existing, local_member]
            }
            self._peer_states = {s.member.sender_id: s for s in states}

            await self._signaling.subscribe_members(
                registered_room.room_id,
                lambda members: self._handle_members_change(
                    members, on_members_change))
            await self._signaling.subscribe_offers(
                registered_room.room_id,
                local_member.sender_id,
                self._handle_incoming_offer,
            )
            return registered_room, list(states)
        except SignalingError:
            if registered_room and local_member:
                await self._cleanup_join_failure(
                    registered_room.room_id,
                    local_member.sender_id,
                    existing_ids,
                )
            else:
                await self._peer_manager.close_all()
            self._busy = False
            raise

    async def leave_room(self) -> None:
        """Close all peer sockets and remove local membership/signaling data."""
        offer_tasks = list(self._offer_tasks.values())
        for task in offer_tasks:
            task.cancel()
        await asyncio.gather(
            *offer_tasks, *self._close_tasks, return_exceptions=True)
        self._offer_tasks.clear()

        await self._peer_manager.close_all()
        if self.room and self.local_member:
            peer_ids = [
                sid for sid in self._members if sid != self.local_member.sender_id
            ]
            await self._cleanup_join_failure(
                self.room.room_id, self.local_member.sender_id, peer_ids)
        self.room = None
        self.local_member = None
        self._members.clear()
        self._peer_states.clear()
        self._busy = False

    def _handle_members_change(
        self, members: list[Member], callback: MembersCallback
    ) -> None:
        """Update cached members, drop peers that left, and notify the UI."""
        current = {m.sender_id: m for m in members}
        left_ids = self._members.keys() - current.keys()
        self._members = current
        for sender_id in left_ids:
            self._disconnect_peer(sender_id)
        callback(members)
        if left_ids and self._on_peers_change:
            self._on_peers_change(list(self._peer_states.values()))

    def _disconnect_peer(self, sender_id: int) -> None:
        """Forget a peer that left and close its connection in the background."""
        self._peer_states.pop(sender_id, None)
        offer_task = self._offer_tasks.pop(sender_id, None)
        if offer_task:
            offer_task.cancel()
        task = asyncio.create_task(self._peer_manager.close_peer(sender_id))
        self._close_tasks.add(task)
        task.add_done_callback(self._close_tasks.discard)

    def _handle_incoming_offer(
        self, from_id: int, offer: SignalDescription
    ) -> None:
        """Answer an offer from a newly joining participant in the background."""
        if not self.room or not self.local_member:
            return
        previous = self._offer_tasks.get(from_id)
        if previous:
            previous.cancel()  # a newer offer replaces the unfinished one
        task = asyncio.create_task(self._answer_and_update(from_id, offer))
        self._offer_tasks[from_id] = task
        task.add_done_callback(
            lambda done: self._forget_offer_task(from_id, done))

    def _forget_offer_task(self, from_id: int, task: asyncio.Task) -> None:
        """Drop a finished offer task unless a newer one replaced it."""
        if self._offer_tasks.get(from_id) is task:
            del self._offer_tasks[from_id]

    async def _answer_and_update(
        self, from_id: int, offer: SignalDescription
    ) -> None:
        """Run ICE negotiation as the controlled side and update UI state."""
        if not self.room or not self.local_member:
            return
        state = await self._peer_manager.accept_offer(
            self.room.room_id,
            self.local_member.sender_id,
            from_id,
            offer,
            self._signaling,
        )
        member = self._members.get(from_id, state.member)
        self._peer_states[from_id] = PeerState(
            member=member,
            status=state.status,
            reason=state.reason,
            candidate_type=state.candidate_type,
        )
        if self._on_peers_change:
            self._on_peers_change(list(self._peer_states.values()))

    async def _cleanup_join_failure(
        self, room_id: str, sender_id: int, peer_ids: list[int]
    ) -> None:
        """Best-effort cleanup of sockets, signaling data, and membership."""
        await self._peer_manager.close_all()
        try:
            await self._signaling.delete_member_signals(
                room_id, sender_id, peer_ids)
        except SignalingError:
            pass
        try:
            await self._signaling.remove_member(room_id, sender_id)
        except SignalingError:
            pass

    @staticmethod
    def _validate(value: str, field: str, limit: int) -> str:
        """Trim `value` and check its length."""
        value = value.strip()
        if not 1 <= len(value) <= limit:
            raise ValueError(f"{field} must have 1 to {limit} characters.")
        return value

    @staticmethod
    def _validate_room_id(room_id: str) -> str:
        """Trim and validate Room ID format (32 lowercase hex chars)."""
        cleaned = room_id.strip().lower()
        if not re.fullmatch(ROOM_ID_PATTERN, cleaned):
            raise ValueError(
                "Room ID must be a 32-character hexadecimal string.")
        return cleaned
