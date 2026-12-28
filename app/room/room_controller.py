"""Room rules and use case logic. It knows nothing about widgets or HTTP.

RoomController is the coordinator between the other layers:

    UI  ->  RoomController  ->  SignalingClient  (who is in the room?)
                            ->  PeerManager      (UDP connection to each peer)

It never calls the UI directly. Instead, the UI passes in functions
("callbacks") that the controller calls when something changes.
"""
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
    """No existing participant could be reached when joining a room (E5)."""

    def __init__(self, states: list[PeerState]) -> None:
        """Build one message that lists the reason for each peer.

        Args:
            states: The failed attempts; empty if nobody was in the room.
        """
        self.states = states
        reasons = "; ".join(
            f"{s.member.name}: {s.reason}" for s in states
        ) or "there is nobody in this room"
        super().__init__(f"All connections failed ({reasons}).")


class RoomController:
    """Coordinates room actions for UC1 (Create) and UC2 (Join)."""

    def __init__(
        self, signaling: SignalingClient, peer_manager: PeerManager
    ) -> None:
        """Start outside any room.

        Args:
            signaling: Access to Firebase. Tests pass a fake one.
            peer_manager: Owner of the UDP connections. Tests pass a fake one.
        """
        self._signaling = signaling
        self._peer_manager = peer_manager
        self._busy = False  # True while entering a room or inside one
        self.room: Room | None = None
        self.local_member: Member | None = None
        self._members: dict[int, Member] = {}         # by sender_id
        self._peer_states: dict[int, PeerState] = {}  # by sender_id
        self._on_peers_change: PeersCallback | None = None
        # Background work. We keep references so that we can cancel it, and
        # because asyncio may drop a task that nobody refers to.
        self._join_task: asyncio.Task | None = None
        self._offer_tasks: dict[int, asyncio.Task] = {}  # by sender_id
        self._close_tasks: set[asyncio.Task] = set()

    @property
    def members(self) -> list[Member]:
        """Everyone in the room, including us, sorted by sender_id."""
        return sorted(self._members.values(), key=lambda m: m.sender_id)

    async def create_room(
        self,
        title: str,
        name: str,
        on_members_change: MembersCallback,
        on_peers_change: PeersCallback | None = None,
    ) -> Room:
        """Run use case UC1: Create Meeting Room.

        Args:
            title: Room title typed by the user.
            name: Display name typed by the user.
            on_members_change: Called with the member list when it changes.
            on_peers_change: Called with all peer states when one changes.

        Returns:
            The new room.

        Raises:
            ValueError: The title or name is empty or too long (A1).
            SignalingError: Firebase cannot be reached (E1).
        """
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
            await self._subscribe(room, creator, on_members_change)
        except SignalingError:
            self._busy = False
            await self._signaling.stop_listening()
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
        """Run use case UC2: Join a Meeting (steps 4-10).

        The method either succeeds completely or leaves nothing behind: on any
        problem, the membership, signaling data and sockets are removed before
        the exception reaches the caller.

        Args:
            room_id: Room ID typed by the user.
            name: Display name typed by the user.
            on_members_change: Called with the member list when it changes.
            on_peers_change: Called with all peer states when one changes.

        Returns:
            The room, and the connection state of each peer. Some states may
            be FAILED, but at least one is CONNECTED (A2).

        Raises:
            ValueError: The Room ID or name is empty or malformed (E1).
            RoomNotFoundError: The room does not exist (E2).
            RoomFullError: The room already has 5 participants (E3).
            SignalingError: Firebase cannot be reached (E4).
            AllConnectionsFailedError: No peer could be reached (E5).
        """
        if self._busy:
            raise RuntimeError("You are already creating or in a room.")
        # Step 4: check the input before using the network (E1).
        room_id = self._validate_room_id(room_id)
        name = self._validate(name, "Display name", MAX_NAME_LENGTH)

        self._busy = True
        self._on_peers_change = on_peers_change
        self._join_task = asyncio.current_task()  # lets leave_room() stop us
        try:
            # Steps 5-7: check the room, register, and get the member list.
            self.room, self.local_member, existing = (
                await self._signaling.join_room(room_id, name))
            self._members = {
                m.sender_id: m for m in [*existing, self.local_member]}

            # Listen BEFORE connecting. Another user may join while we are
            # still connecting; they already see us as an existing participant
            # and wait for our answer.
            await self._subscribe(
                self.room, self.local_member, on_members_change)

            # Steps 8-10: one ICE connection per existing participant.
            states = await self._connect_to_peers(existing)
            if not any(s.status == PeerStatus.CONNECTED for s in states):
                raise AllConnectionsFailedError(states)
        except BaseException:
            # E2-E5, and also CancelledError (the window was closed), which is
            # a BaseException but not an Exception. Clean up, then re-raise so
            # that the UI can show the right message.
            await self._abandon_room()
            raise
        finally:
            self._join_task = None

        for state in states:
            sender_id = state.member.sender_id
            # Skip a peer that left meanwhile, and keep a newer state if its
            # sender_id was already taken over by somebody else.
            if sender_id in self._members:
                self._peer_states.setdefault(sender_id, state)
        return self.room, list(self._peer_states.values())

    async def leave_room(self) -> None:
        """Leave the room, or stop a join that is still in progress."""
        if self._join_task:
            # join_room() cleans up after itself when it is cancelled.
            self._join_task.cancel()
            await asyncio.gather(self._join_task, return_exceptions=True)
        await self._abandon_room()

    async def _subscribe(
        self, room: Room, me: Member, on_members_change: MembersCallback
    ) -> None:
        """Start watching the member list and the offers addressed to us.

        Args:
            room: The room to watch.
            me: Our own membership.
            on_members_change: Called with the member list when it changes.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._signaling.subscribe_members(
            room.room_id,
            lambda members: self._handle_members_change(
                members, on_members_change))
        await self._signaling.subscribe_offers(
            room.room_id, me.sender_id, self._handle_incoming_offer)

    async def _connect_to_peers(self, peers: list[Member]) -> list[PeerState]:
        """Connect to all peers at the same time.

        Running the attempts concurrently means that the user waits for the
        slowest peer, not for the sum of all of them.

        Args:
            peers: The participants who were in the room before us.

        Returns:
            One state per peer, in the same order.

        Raises:
            SignalingError: Firebase cannot be reached (E4).
        """
        tasks = [
            asyncio.create_task(self._peer_manager.connect_as_joiner(
                self.room.room_id, self.local_member.sender_id, peer,
                self._signaling))
            for peer in peers
        ]
        try:
            return await asyncio.gather(*tasks)
        finally:
            # If one attempt raises, gather() stops waiting but the others
            # keep running. Stop them too, so that no socket stays open. On
            # success all tasks are finished and cancel() does nothing.
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _abandon_room(self) -> None:
        """Release everything that belongs to the current room, if any.

        Used both for leaving and for a failed join. Afterwards the user is
        outside any room and may create or join another one.
        """
        # 1. Stop reacting to events from the room.
        await self._signaling.stop_listening()
        offer_tasks = list(self._offer_tasks.values())
        for task in offer_tasks:
            task.cancel()
        await asyncio.gather(
            *offer_tasks, *self._close_tasks, return_exceptions=True)

        # 2. Close the UDP sockets.
        await self._peer_manager.close_all()

        # 3. Remove our data from Firebase. The membership goes last: as soon
        #    as it is gone, somebody else may receive our sender_id, and we
        #    must not delete their signaling data. If Firebase is unreachable
        #    there is nothing more we can do, so errors are ignored.
        if self.room and self.local_member:
            room_id, my_id = self.room.room_id, self.local_member.sender_id
            peer_ids = [sid for sid in self._members if sid != my_id]
            try:
                await self._signaling.delete_member_signals(
                    room_id, my_id, peer_ids)
            except SignalingError:
                pass
            try:
                await self._signaling.remove_member(room_id, my_id)
            except SignalingError:
                pass

        # 4. Forget the local state.
        self.room = None
        self.local_member = None
        self._members.clear()
        self._peer_states.clear()
        self._offer_tasks.clear()
        self._busy = False

    def _handle_members_change(
        self, members: list[Member], callback: MembersCallback
    ) -> None:
        """Update cached members, drop peers that left, and notify the UI.

        Args:
            members: The complete new member list.
            callback: The UI function to call.
        """
        current = {m.sender_id: m for m in members}
        left_ids = self._members.keys() - current.keys()
        self._members = current
        for sender_id in left_ids:
            self._disconnect_peer(sender_id)
        callback(members)
        if left_ids and self._on_peers_change:
            self._on_peers_change(list(self._peer_states.values()))

    def _disconnect_peer(self, sender_id: int) -> None:
        """Forget a peer that left and close its connection in the background.

        Args:
            sender_id: The peer that left.
        """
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
        """Start answering a new participant (UC2 step 9, the other side).

        This is a normal function called by the offer listener, so it cannot
        wait. The slow work runs in a background task instead.

        Args:
            from_id: sender_id of the joiner.
            offer: The joiner's ICE credentials and candidates.
        """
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
        """Drop a finished offer task unless a newer one replaced it.

        Args:
            from_id: sender_id of the joiner.
            task: The task that finished.
        """
        if self._offer_tasks.get(from_id) is task:
            del self._offer_tasks[from_id]

    async def _answer_and_update(
        self, from_id: int, offer: SignalDescription
    ) -> None:
        """Answer one offer, then show the resulting state in the UI.

        Args:
            from_id: sender_id of the joiner.
            offer: The joiner's ICE credentials and candidates.
        """
        if not self.room or not self.local_member:
            return
        state = await self._peer_manager.accept_offer(
            self.room.room_id,
            self.local_member.sender_id,
            from_id,
            offer,
            self._signaling,
        )
        # PeerManager only knows the sender_id; add the real display name.
        self._peer_states[from_id] = PeerState(
            member=self._members.get(from_id, state.member),
            status=state.status,
            reason=state.reason,
            candidate_type=state.candidate_type,
        )
        if self._on_peers_change:
            self._on_peers_change(list(self._peer_states.values()))

    @staticmethod
    def _validate(value: str, field: str, limit: int) -> str:
        """Trim a text field and check its length.

        Args:
            value: Text typed by the user.
            field: Field name used in the error message.
            limit: Maximum number of characters.

        Returns:
            The trimmed text.

        Raises:
            ValueError: The text is empty or too long.
        """
        value = value.strip()
        if not 1 <= len(value) <= limit:
            raise ValueError(f"{field} must have 1 to {limit} characters.")
        return value

    @staticmethod
    def _validate_room_id(room_id: str) -> str:
        """Trim a Room ID and check its format.

        Args:
            room_id: Text typed or pasted by the user.

        Returns:
            The Room ID in lower case.

        Raises:
            ValueError: It is not 32 hexadecimal characters.
        """
        cleaned = room_id.strip().lower()
        if not re.fullmatch(ROOM_ID_PATTERN, cleaned):
            raise ValueError(
                "Room ID must be a 32-character hexadecimal string.")
        return cleaned
