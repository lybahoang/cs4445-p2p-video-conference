"""Room rules and use case logic. It knows nothing about widgets or HTTP.

RoomController is the coordinator between the other layers:

    UI  ->  RoomController  ->  SignalingClient  (who is in the room?)
                            ->  PeerManager      (UDP connection to each peer)
                            ->  PresenceService  (is each peer still there?)
                            ->  CameraService    (stopped when we leave)
                            ->  AudioService     (microphone and speaker)
                            ->  ChatService      (messages to each peer)

It never calls the UI directly. Instead, the UI passes in functions
("callbacks") that the controller calls when something changes.
"""
import asyncio
import re
from typing import Callable

from app.config import (LEAVE_TIMEOUT, LEFTOVER_DELAY, LEFTOVER_RETRY_INTERVAL,
                        MAX_NAME_LENGTH, MAX_TITLE_LENGTH, ROOM_ID_PATTERN)
from app.models import (ChatMessage, Member, PeerState, PeerStatus, Room,
                        SignalDescription)
from app.network.peer_manager import PeerManager
from app.protocol.packet_router import PacketRouter
from app.services.media_state_service import MediaStateService
from app.services.audio_service import AudioService
from app.services.camera_service import CameraService
from app.services.media_state_service import MediaStateService
from app.services.chat_service import ChatCallback, ChatService
from app.services.presence_service import PresenceService
from app.services.screen_service import ScreenService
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
    """Coordinates UC1 (Create), UC2 (Join), UC3 (Leave) and UC4 (Chat)."""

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
        self._departed: set[int] = set()  # gone, but still listed on Firebase
        self._on_members_change: MembersCallback | None = None
        self._on_peers_change: PeersCallback | None = None
        # Called after the others have removed us from the room, for example
        # because our network was down for too long.
        self.on_removed: Callable[[], None] | None = None
        self._router = PacketRouter(peer_manager)
        self._presence = PresenceService(
            self._router,
            on_leave=self._handle_peer_leave,
            on_timeout=self._handle_peer_timeout)
        self._media_state = MediaStateService(self._router)
        self._screen = ScreenService(self._router, self._media_state)
        self._media_state = MediaStateService(
            self._router, lambda: self._presence.watched_ids)
        # The UI switches the camera on and off and receives the images.
        self.camera = CameraService(
            self._router, self._media_state,
            lambda: self._presence.watched_ids)
        self.audio = AudioService(
            self._router, self._media_state,
            lambda: self._presence.watched_ids)
        # UC4: set by the UI. The first is called for each message from
        # another participant, the second when the delivery of one of our own
        # messages makes progress.
        self.on_chat_message: ChatCallback | None = None
        self.on_chat_update: ChatCallback | None = None
        self._chat = ChatService(
            self._router,
            on_message=self._handle_chat_message,
            on_delivery_change=self._handle_chat_update)
        # Background work. We keep references so that we can cancel it, and
        # because asyncio may drop a task that nobody refers to.
        self._join_task: asyncio.Task | None = None
        self._offer_tasks: dict[int, asyncio.Task] = {}  # by sender_id
        self._close_tasks: set[asyncio.Task] = set()
        self._leftover_tasks: dict[int, asyncio.Task] = {}  # by sender_id
        self._leave_task: asyncio.Task | None = None

    @property
    def screen(self) -> ScreenService:
        """Screen-sharing service owned by this room controller."""
        return self._screen

    @property
    def members(self) -> list[Member]:
        """Everyone in the room, including us, sorted by sender_id."""
        present = [m for m in self._members.values()
                   if m.sender_id not in self._departed]
        return sorted(present, key=lambda m: m.sender_id)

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
        self._on_members_change = on_members_change
        self._on_peers_change = on_peers_change
        room = Room(self._signaling.generate_room_id(), title)
        creator = Member(sender_id=1, name=name)
        try:
            await self._signaling.create_room(room, creator)
            await self._subscribe(room, creator)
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
        self._router.local_id = creator.sender_id
        self._media_state.start()
        self.camera.enter_room()
        await self.audio.enter_room()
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
        self._on_members_change = on_members_change
        self._on_peers_change = on_peers_change
        self._join_task = asyncio.current_task()  # lets leave_room() stop us
        try:
            # Steps 5-7: check the room, register, and get the member list.
            self.room, self.local_member, existing = (
                await self._signaling.join_room(room_id, name))
            self._members = {
                m.sender_id: m for m in [*existing, self.local_member]}
            self._router.local_id = self.local_member.sender_id

            # Listen BEFORE connecting. Another user may join while we are
            # still connecting; they already see us as an existing participant
            # and wait for our answer.
            await self._subscribe(self.room, self.local_member)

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
            if sender_id in self._members and sender_id not in self._departed:
                self._peer_states.setdefault(sender_id, state)
        self._media_state.start()
        self.camera.enter_room()
        await self.audio.enter_room()
        return self.room, list(self._peer_states.values())

    async def leave_room(self) -> bool:
        """Run use case UC3: Leave a Meeting (steps 4-10).

        It also stops a join that is still in progress, and does nothing if
        the user is not in a room. It never raises SignalingError, because a
        network problem must not keep the user in the meeting (BR2).

        Returns:
            True if our data was removed from Firebase. False if some of it
            may still be there (E1); the remaining participants remove it.
        """
        # shield(): if our caller is cancelled, the clean-up still finishes.
        return await asyncio.shield(self._start_leaving(update_server=True))

    def send_chat(self, text: str) -> ChatMessage:
        """Run use case UC4: Send a chat message to the room (steps 2-4).

        It returns before the message has been delivered; on_chat_update
        reports the progress.

        Args:
            text: The message typed by the user.

        Returns:
            The message, to be shown in our own chat.

        Raises:
            ValueError: The text is empty or too long (E1).
            NoRecipientError: No participant is connected (E2).
        """
        if not self.room or not self.local_member:
            raise RuntimeError("You are not in a room.")
        others = [m for m in self.members if m != self.local_member]
        return self._chat.send(self.local_member, text, others)

    def _handle_chat_message(self, message: ChatMessage) -> None:
        """Pass a message from another participant to the UI (UC4 step 6).

        Args:
            message: The received message.
        """
        if self.on_chat_message:
            self.on_chat_message(message)

    def _handle_chat_update(self, message: ChatMessage) -> None:
        """Tell the UI about the delivery of our own message (UC4 step 7).

        Args:
            message: The message whose delivery has changed.
        """
        if self.on_chat_update:
            self.on_chat_update(message)

    def _start_leaving(self, update_server: bool) -> asyncio.Task:
        """Leave in a background task, or return the one already running.

        The user may close the window while "Leave Meeting" is still working.
        Sharing one task makes sure that the clean-up runs only once.

        Args:
            update_server: False if our data is already gone from Firebase.

        Returns:
            The task; its result is the return value of leave_room().
        """
        if not self._leave_task:
            self._leave_task = asyncio.create_task(self._leave(update_server))
        return self._leave_task

    async def _leave(self, update_server: bool) -> bool:
        """Do the work of leave_room(); see there.

        Args:
            update_server: False if our data is already gone from Firebase.

        Returns:
            True unless some of our data may still be on Firebase.
        """
        try:
            if self._join_task:
                # join_room() cleans up after itself when it is cancelled.
                self._join_task.cancel()
                await asyncio.gather(self._join_task, return_exceptions=True)
            return await self._abandon_room(update_server)
        finally:
            self._leave_task = None

    async def _subscribe(self, room: Room, me: Member) -> None:
        """Start watching the member list and the offers addressed to us.

        Args:
            room: The room to watch.
            me: Our own membership.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._signaling.subscribe_members(
            room.room_id, self._handle_members_change)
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
            asyncio.create_task(self._connect_to_peer(peer)) for peer in peers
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

    async def _connect_to_peer(self, peer: Member) -> PeerState:
        """Connect to one participant and start watching the connection.

        Args:
            peer: The participant.

        Returns:
            The resulting connection state.

        Raises:
            SignalingError: Firebase cannot be reached (E4).
        """
        state = await self._peer_manager.connect_as_joiner(
            self.room.room_id, self.local_member.sender_id, peer,
            self._signaling)
        if state.status == PeerStatus.CONNECTED:
            # Watch at once: the other attempts may take many more seconds.
            self._presence.watch(peer.sender_id)
            self._media_state.add_peer(peer.sender_id)
            self._screen.add_peer(peer.sender_id)
            self._chat.add_peer(peer)
        return state

    async def _abandon_room(self, update_server: bool = True) -> bool:
        """Release everything that belongs to the current room, if any.

        Used both for leaving (UC3 steps 4-10) and for a failed join.
        Afterwards the user is outside any room and may create or join
        another one.

        Args:
            update_server: False if our data is already gone from Firebase.

        Returns:
            True unless some of our data may still be on Firebase.
        """
        # Step 4: stop reacting to events from the room, including connections
        # that are still being set up, and stop screen sharing and periodic
        # MEDIA_STATE updates before LEAVE packets go out.
        # that are still being set up. Screen sharing must also be stopped
        # here once it exists.
        # that are still being set up. Microphone and screen sharing must also
        # be stopped here once they exist.
        self._chat.stop()
        await self.camera.leave_room()
        await self.audio.leave_room()
        await self._signaling.stop_listening()
        tasks = [*self._offer_tasks.values(), *self._leftover_tasks.values()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(
            *tasks, *self._close_tasks, return_exceptions=True)

        await self._screen.reset()
        await self._media_state.reset()

        # Step 5: say goodbye while the connections are still open.
        await self._presence.announce_leave()

        # Step 7: close the UDP sockets.
        await self._peer_manager.close_all()
        # No more packets can arrive now. Other people will have the same
        # sender_ids in the next room, so forget what we know about them.
        self.camera.forget_all()
        self.audio.forget_all()
        self._media_state.stop()

        # Sweep any stray packets that arrived during announce_leave() so the
        # next meeting starts with completely clean media and fragment state.
        await self._screen.reset()
        await self._media_state.reset()
        self._router.forget_all_peers()
        self._router.local_id = 0

        # Steps 8-10: remove our data from Firebase.
        server_updated = True
        if update_server and self.room and self.local_member:
            server_updated = await self._remove_own_data()

        # Forget the local state.
        self.room = None
        self.local_member = None
        self._members.clear()
        self._peer_states.clear()
        self._offer_tasks.clear()
        self._leftover_tasks.clear()
        self._departed.clear()
        self._busy = False
        return server_updated

    async def _remove_own_data(self) -> bool:
        """Remove us from Firebase, and the room too if it is now empty.

        The membership goes after the signaling data: as soon as it is gone,
        somebody else may receive our sender_id, and we must not delete their
        signaling data (BR3).

        Returns:
            True if everything was removed. If Firebase is unreachable (E1)
            the result is False instead of an exception, because the user can
            always leave (BR2).
        """
        room_id, my_id = self.room.room_id, self.local_member.sender_id
        peer_ids = [sid for sid in self._members if sid != my_id]
        steps = (
            lambda: self._signaling.delete_member_signals(
                room_id, my_id, peer_ids),
            lambda: self._signaling.remove_member(room_id, my_id),
            lambda: self._signaling.delete_room_if_empty(room_id),
        )
        complete = True
        try:
            # One limit for all requests together, so that a user without
            # Internet does not wait for several timeouts in a row.
            async with asyncio.timeout(LEAVE_TIMEOUT):
                for step in steps:
                    try:
                        await step()
                    except SignalingError:
                        complete = False  # still try the next step
        except TimeoutError:
            complete = False
        return complete

    def _handle_peer_leave(self, sender_id: int) -> None:
        """React to a LEAVE packet (UC3 step 6, the other side).

        The peer normally removes its own data from Firebase right after the
        packet. We only do it if the data is still there much later (E1).

        Args:
            sender_id: The peer that is leaving.
        """
        self._mark_departed(sender_id, LEFTOVER_DELAY)

    def _handle_peer_timeout(self, sender_id: int) -> None:
        """React to a peer that sent nothing for PEER_TIMEOUT seconds (E3).

        Args:
            sender_id: The silent peer.
        """
        self._mark_departed(sender_id, 0)

    def _mark_departed(self, sender_id: int, delay: float) -> None:
        """Disconnect a peer that is gone but still a member on Firebase.

        Args:
            sender_id: The peer.
            delay: Seconds to wait before removing its data for it.
        """
        gone = self._members.get(sender_id)
        if not gone:
            return  # Firebase told us first; everything is done already
        self._departed.add(sender_id)
        self._disconnect_peer(sender_id)
        self._cancel_leftover_task(sender_id)
        self._leftover_tasks[sender_id] = asyncio.create_task(
            self._remove_leftovers(gone, delay))
        self._notify_ui(peers_changed=True)

    async def _remove_leftovers(self, gone: Member, delay: float) -> None:
        """Remove the data of a departed peer from Firebase (BR5).

        The task is cancelled as soon as the peer disappears from the member
        list, so usually it has nothing to do.

        Args:
            gone: The departed peer.
            delay: Seconds to wait first.
        """
        await asyncio.sleep(delay)
        while True:
            try:
                still_member = await self._signaling.remove_leftover_member(
                    self.room.room_id, self.local_member, gone)
                break
            except SignalingError:
                # Perhaps it is our own network that is down. Try again later.
                await asyncio.sleep(LEFTOVER_RETRY_INTERVAL)
        if not still_member:
            self._handle_own_removal()

    def _handle_own_removal(self) -> None:
        """Close the room on our side after the others removed us.

        They have closed their connections to us, so staying on the meeting
        screen would be misleading. The user can join again.
        """
        if self._leave_task:
            return  # we are leaving anyway
        task = self._start_leaving(update_server=False)
        task.add_done_callback(
            lambda _: self.on_removed() if self.on_removed else None)

    def _cancel_leftover_task(self, sender_id: int) -> None:
        """Stop a planned removal, if there is one.

        Args:
            sender_id: The departed peer.
        """
        task = self._leftover_tasks.pop(sender_id, None)
        if task:
            task.cancel()

    def _notify_ui(self, peers_changed: bool) -> None:
        """Send the current members, and maybe the peer states, to the UI.

        Args:
            peers_changed: True if the connection states changed too.
        """
        if self._on_members_change:
            self._on_members_change(self.members)
        if peers_changed and self._on_peers_change:
            self._on_peers_change(list(self._peer_states.values()))

    def _handle_members_change(self, members: list[Member]) -> None:
        """Update cached members, drop peers that left, and notify the UI.

        This is UC3 step 9 on the side of the remaining participants.

        Args:
            members: The complete new member list.
        """
        current = {m.sender_id: m for m in members}
        if self.local_member and self.local_member not in members:
            self._handle_own_removal()
            return
        left_ids = self._members.keys() - current.keys()
        self._members = current
        for sender_id in left_ids:
            self._departed.discard(sender_id)
            self._cancel_leftover_task(sender_id)
            self._disconnect_peer(sender_id)
        self._notify_ui(peers_changed=bool(left_ids))

    async def close(self) -> None:
        """Shut down background worker threads when the application exits."""
        await self._screen.close()

    def _disconnect_peer(self, sender_id: int) -> None:
        """Forget a peer that left and close its connection in the background.

        Args:
            sender_id: The peer that left.
        """
        self._presence.unwatch(sender_id)
        self._router.forget_peer(sender_id)
        self._media_state.remove_peer(sender_id)
        self._screen.remove_peer(sender_id)
        self._forget_media(sender_id)
        self._chat.remove_peer(sender_id)
        self._peer_states.pop(sender_id, None)
        offer_task = self._offer_tasks.pop(sender_id, None)
        if offer_task:
            offer_task.cancel()
        task = asyncio.create_task(self._peer_manager.close_peer(sender_id))
        self._close_tasks.add(task)
        task.add_done_callback(self._close_tasks.discard)

    def _forget_media(self, sender_id: int) -> None:
        """Drop the media data of a peer, since sender_ids are reused (BR3).

        Args:
            sender_id: The peer that left.
        """
        self.camera.forget(sender_id)
        self.audio.forget(sender_id)
        self._media_state.forget(sender_id)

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
        # An offer always comes from a new owner of this sender_id. Clear the
        # previous owner's fragment history and media state BEFORE accepting
        # the offer, not after ICE connects, because packets from the new peer
        # may already arrive before watch() runs.
        self._router.forget_peer(from_id)
        self._media_state.remove_peer(from_id)
        self._screen.remove_peer(from_id)
        self._departed.discard(from_id)
        self._cancel_leftover_task(from_id)
        self._forget_media(from_id)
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
        member = self._members.get(from_id, state.member)
        if state.status == PeerStatus.CONNECTED:
            self._presence.watch(from_id)
            self._media_state.add_peer(from_id)
            self._screen.add_peer(from_id)
        # PeerManager only knows the sender_id; add the real display name.
            self._chat.add_peer(member)
        self._peer_states[from_id] = PeerState(
            member=member,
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
