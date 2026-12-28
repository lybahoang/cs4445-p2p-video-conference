"""Room rules and use case logic. It knows nothing about widgets or HTTP."""
from app.config import MAX_NAME_LENGTH, MAX_TITLE_LENGTH
from app.models import Member, Room
from app.signaling.signaling_client import (MembersCallback, SignalingClient,
                                            SignalingError)


class RoomController:
    """Coordinates room actions, like a room manager."""

    def __init__(self, signaling: SignalingClient) -> None:
        """Receive the signaling client (passed in so tests can fake it)."""
        self._signaling = signaling
        self._busy = False  # True while creating a room or already inside one
        self.room: Room | None = None
        self.local_member: Member | None = None

    async def create_room(self, title: str, name: str,
                          on_members_change: MembersCallback) -> Room:
        """Run use case UC-01: Create Meeting Room.

        Args:
            title: room title entered by the user.
            name: display name of the creator.
            on_members_change: called when the member list changes.

        Returns:
            The created room.

        Raises:
            ValueError: invalid input (alternative flow A1).
            SignalingError: Firebase failure (exception flow E1).
            RuntimeError: the user is already creating or inside a room.
        """
        if self._busy:
            raise RuntimeError("You are already creating or in a room.")
        title = self._validate(title, "Room title", MAX_TITLE_LENGTH)
        name = self._validate(name, "Display name", MAX_NAME_LENGTH)

        self._busy = True
        room = Room(self._signaling.generate_room_id(), title)
        creator = Member(sender_id=1, name=name)  # BR3
        try:
            await self._signaling.create_room(room, creator)
            await self._signaling.subscribe_members(room.room_id,
                                                    on_members_change)
        except SignalingError:
            self._busy = False
            try:
                # The write may have reached the server even if it "failed".
                await self._signaling.delete_room(room.room_id)
            except SignalingError:
                pass  # best effort: report the original error instead
            raise
        self.room, self.local_member = room, creator
        return room

    @staticmethod
    def _validate(value: str, field: str, limit: int) -> str:
        """Trim `value` and check its length.

        Returns:
            The trimmed text.

        Raises:
            ValueError: if it is empty or longer than `limit`.
        """
        value = value.strip()
        if not 1 <= len(value) <= limit:
            raise ValueError(f"{field} must have 1 to {limit} characters.")
        return value
