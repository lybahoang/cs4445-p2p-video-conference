"""Reads and writes rooms and ICE signals via the Firebase REST API.

Only signaling data goes through here, never chat or media (BR5).

Database layout:
    rooms/<room_id> = {
        title,
        created_at,
        members: {m1: {name}, ...},
        signals: {
            m<to_id>: {
                m<from_id>: {
                    offer: {ufrag, password, candidates: [...]},
                    answer: {ufrag, password, candidates: [...]},
                }
            }
        }
    }
Member keys start with "m" because Firebase turns numeric keys into arrays.

How to read "signals": signals/m<X> is the inbox of member X. Joiner 3 writes
its offer to the inbox of member 1 (signals/m1/m3/offer), and member 1 writes
its answer to the inbox of member 3 (signals/m3/m1/answer).

Firebase offers three HTTP features that we use here:
    * REST: every node is a URL ending in ".json" (GET, PUT, DELETE).
    * ETag: a version tag of a node, used for transactions (see join_room()).
    * Server-Sent Events (SSE): a GET request that stays open, on which the
      server sends a line of text whenever the data changes.
"""
import asyncio
import json
import uuid
from typing import Callable

import aiohttp

from app.config import (MAX_MEMBERS, REQUEST_TIMEOUT, SIGNAL_POLL_INTERVAL,
                        TRANSACTION_MAX_RETRIES)
from app.models import Member, Room, SignalDescription

MembersCallback = Callable[[list[Member]], None]
OfferCallback = Callable[[int, SignalDescription], None]


class SignalingError(Exception):
    """Firebase could not be reached or rejected a request."""


class RoomNotFoundError(SignalingError):
    """The requested room does not exist (E2)."""


class RoomFullError(SignalingError):
    """The room already has the maximum number of members (E3)."""


class SignalingClient:
    """The only class in the project that knows about Firebase."""

    def __init__(self, database_url: str) -> None:
        """Store the database URL. The HTTP session is created on first use.

        Args:
            database_url: Firebase URL without a trailing slash.
        """
        self._base_url = database_url
        self._session: aiohttp.ClientSession | None = None
        self._listener: asyncio.Task | None = None        # member watcher
        self._offer_listener: asyncio.Task | None = None  # offer watcher

    def generate_room_id(self) -> str:
        """Return a new random ID (32 hex characters), unique in practice."""
        return uuid.uuid4().hex

    async def create_room(self, room: Room, creator: Member) -> None:
        """Write the room and its first member in one request.

        Args:
            room: The new room.
            creator: Its first member.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request("PUT", f"rooms/{room.room_id}", {
            "title": room.title,
            "created_at": {".sv": "timestamp"},
            "members": {f"m{creator.sender_id}": {"name": creator.name}},
        })

    async def delete_room(self, room_id: str) -> None:
        """Remove a room. Used to clean up after a failed creation.

        Args:
            room_id: The room to remove.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request("DELETE", f"rooms/{room_id}")

    async def join_room(
        self, room_id: str, name: str
    ) -> tuple[Room, Member, list[Member]]:
        """Check the room and register the user in it (UC2 steps 5-7).

        Problem: two users may join at the same moment. Both could read
        "4 members", both could take sender_id 5, and one would overwrite the
        other. The check and the write must therefore act as one transaction.

        Solution (optimistic locking):
            1. Read the member list together with its ETag (version tag).
            2. Choose a free sender_id.
            3. Write the new list with the header "If-Match: <ETag>". Firebase
               accepts it only if the list has not changed since step 1;
               otherwise it replies 412 and we start again from step 1.

        Args:
            room_id: The room to join.
            name: Display name of the user.

        Returns:
            The room, our own membership, and the members who were there
            before us.

        Raises:
            RoomNotFoundError: The room does not exist (E2).
            RoomFullError: The room already has MAX_MEMBERS (E3).
            SignalingError: Firebase cannot be reached, or other users kept
                changing the list during every retry (E4).
        """
        title = await self._request("GET", f"rooms/{room_id}/title")
        if title is None:
            raise RoomNotFoundError("Room not found")

        for _ in range(TRANSACTION_MAX_RETRIES):
            members_data, etag = await self._request_with_etag(
                f"rooms/{room_id}/members")
            if not members_data:
                # The last member has just left, so the room is being deleted
                # (UC3 BR4). Joining now would create a room without a title.
                raise RoomNotFoundError("Room not found")
            members_map = dict(members_data)

            # BR3: take the lowest sender_id that nobody uses. If 1-5 are all
            # taken, the room is full (BR1).
            used_ids = {int(key[1:]) for key in members_map}
            free_id = next(
                (i for i in range(1, MAX_MEMBERS + 1) if i not in used_ids),
                None)
            if free_id is None:
                raise RoomFullError("Room is full")

            existing = self._parse_members(members_map)
            members_map[f"m{free_id}"] = {"name": name}

            status = await self._conditional_put(
                f"rooms/{room_id}/members", members_map, etag)
            if status == 200:
                return (
                    Room(room_id=room_id, title=str(title)),
                    Member(sender_id=free_id, name=name),
                    existing,
                )
            # HTTP 412 means another client modified members concurrently; retry.
        raise SignalingError("Could not register in room due to concurrent updates.")

    async def remove_member(self, room_id: str, sender_id: int) -> None:
        """Remove one member from the room.

        Args:
            room_id: The room.
            sender_id: The member to remove.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request("DELETE", f"rooms/{room_id}/members/m{sender_id}")

    async def delete_room_if_empty(self, room_id: str) -> None:
        """Delete the room if nobody is in it (UC3 step 10, A3).

        Checking first and deleting later would be dangerous: a user could
        join between the two. As in join_room(), the ETag makes Firebase
        refuse the deletion if anything in the room has changed since we
        looked, and then we look again.

        Args:
            room_id: The room.

        Raises:
            SignalingError: Firebase cannot be reached, or the room kept
                changing during every retry.
        """
        path = f"rooms/{room_id}"
        for _ in range(TRANSACTION_MAX_RETRIES):
            room, etag = await self._request_with_etag(path)
            if not room or room.get("members"):
                return  # already deleted, or still in use
            # In Firebase, writing null to a node deletes it.
            if await self._conditional_put(path, None, etag) == 200:
                return
        raise SignalingError("Could not delete the room.")

    async def remove_leftover_member(
        self, room_id: str, me: Member, gone: Member
    ) -> bool:
        """Remove the data of a member who left without doing it (UC3 BR5).

        When two peers lose contact, each of them believes that the other one
        is gone. The transaction lets only the first one win: the other finds
        that it has been removed itself, and must not remove anybody.

        Args:
            room_id: The room.
            me: Our own membership.
            gone: The member to remove.

        Returns:
            True if `gone` is no longer a member. False if we are no longer a
            member ourselves; then nothing was changed.

        Raises:
            SignalingError: Firebase cannot be reached, or the member list
                kept changing during every retry.
        """
        path = f"rooms/{room_id}/members"
        for _ in range(TRANSACTION_MAX_RETRIES):
            data, etag = await self._request_with_etag(path)
            members = self._parse_members(data or {})
            if me not in members:
                return False
            if gone not in members:
                return True  # somebody else was faster
            others = [m.sender_id for m in members if m != gone]
            # Signaling data first, membership last (BR3).
            await self.delete_member_signals(room_id, gone.sender_id, others)
            remaining = {
                f"m{m.sender_id}": {"name": m.name}
                for m in members if m != gone}
            if await self._conditional_put(path, remaining, etag) == 200:
                return True
        raise SignalingError("Could not remove the member.")

    async def publish_offer(self, room_id: str, from_id: int, to_id: int,
                            desc: SignalDescription) -> None:
        """Put our offer into the inbox of another member (UC2 step 8).

        Args:
            room_id: The room.
            from_id: Our own sender_id.
            to_id: The member who should answer.
            desc: Our ICE credentials and candidates.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request(
            "PUT",
            f"rooms/{room_id}/signals/m{to_id}/m{from_id}/offer",
            self._serialize_signal(desc),
        )

    async def publish_answer(self, room_id: str, from_id: int, to_id: int,
                             desc: SignalDescription) -> None:
        """Put our answer into the inbox of the joiner (UC2 step 9).

        Args:
            room_id: The room.
            from_id: Our own sender_id.
            to_id: The joiner who sent the offer.
            desc: Our ICE credentials and candidates.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request(
            "PUT",
            f"rooms/{room_id}/signals/m{to_id}/m{from_id}/answer",
            self._serialize_signal(desc),
        )

    async def wait_for_answer(self, room_id: str, my_id: int,
                              peer_id: int) -> SignalDescription:
        """Ask Firebase repeatedly until a peer has answered our offer.

        This method has no time limit of its own; the caller sets one with
        asyncio.timeout().

        Args:
            room_id: The room.
            my_id: Our own sender_id.
            peer_id: The member who should answer.

        Returns:
            The peer's ICE credentials and candidates.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        path = f"rooms/{room_id}/signals/m{my_id}/m{peer_id}/answer"
        while True:
            data = await self._request("GET", path)
            if data:
                return self._deserialize_signal(data)
            await asyncio.sleep(SIGNAL_POLL_INTERVAL)

    async def delete_answer(
        self, room_id: str, my_id: int, peer_id: int
    ) -> None:
        """Remove an old answer from our inbox before sending a new offer.

        Args:
            room_id: The room.
            my_id: Our own sender_id.
            peer_id: The member whose answer is removed.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request(
            "DELETE", f"rooms/{room_id}/signals/m{my_id}/m{peer_id}/answer")

    async def delete_member_signals(
        self, room_id: str, sender_id: int, peer_ids: list[int] | None = None
    ) -> None:
        """Remove all signaling data of one member.

        Args:
            room_id: The room.
            sender_id: The member whose inbox is emptied.
            peer_ids: Members whose inbox may contain data written by
                `sender_id`; that data is removed too.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        await self._request("DELETE", f"rooms/{room_id}/signals/m{sender_id}")
        for peer_id in peer_ids or []:
            await self._request(
                "DELETE",
                f"rooms/{room_id}/signals/m{peer_id}/m{sender_id}")

    async def subscribe_members(self, room_id: str,
                                on_change: MembersCallback) -> None:
        """Watch the member list in a background task.

        Args:
            room_id: The room.
            on_change: Called with the complete list after every change.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        stream = await self._open_stream(f"rooms/{room_id}/members")
        self._listener = asyncio.create_task(
            self._listen_members(stream, room_id, on_change))

    async def subscribe_offers(self, room_id: str, my_id: int,
                               on_offer: OfferCallback) -> None:
        """Watch our inbox for offers in a background task.

        Args:
            room_id: The room.
            my_id: Our own sender_id.
            on_offer: Called with (sender_id, offer) for every new offer.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        stream = await self._open_stream(f"rooms/{room_id}/signals/m{my_id}")
        self._offer_listener = asyncio.create_task(
            self._listen_offers(stream, room_id, my_id, on_offer))

    async def stop_listening(self) -> None:
        """Stop watching the room. Does nothing if we are not watching."""
        for task in (self._listener, self._offer_listener):
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self._listener = None
        self._offer_listener = None

    async def close(self) -> None:
        """Stop all listeners and close the network session."""
        await self.stop_listening()
        if self._session:
            await self._session.close()
            self._session = None

    async def _open_stream(self, path: str) -> aiohttp.ClientResponse:
        """Open a Server-Sent Events stream on one node.

        Args:
            path: The node to watch.

        Returns:
            A response that stays open; the caller must close it.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        try:
            stream = await asyncio.wait_for(
                self._get_session().get(
                    self._url(path),
                    headers={"Accept": "text/event-stream"},
                    timeout=aiohttp.ClientTimeout(total=None)),
                REQUEST_TIMEOUT)
            stream.raise_for_status()
            return stream
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise SignalingError(f"Cannot listen on {path}.") from error

    async def _listen_members(self, stream: aiohttp.ClientResponse,
                              room_id: str, on_change: MembersCallback) -> None:
        """Read events until the stream ends (runs in a background task).

        An event only tells us which part changed. Reading the whole list
        again is simpler than applying the change ourselves.

        Args:
            stream: Stream opened by _open_stream().
            room_id: The room.
            on_change: Called with the complete list after every change.
        """
        try:
            async for line in stream.content:
                if line.strip() in (b"event: put", b"event: patch"):
                    data = await self._request("GET", f"rooms/{room_id}/members")
                    on_change(self._parse_members(data or {}))
        except (aiohttp.ClientError, SignalingError) as error:
            print(f"Member listener stopped: {error!r}")
        finally:
            stream.close()

    async def _listen_offers(self, stream: aiohttp.ClientResponse,
                             room_id: str, my_id: int,
                             on_offer: OfferCallback) -> None:
        """Emit each new incoming offer once.

        Offers are told apart by their ICE ufrag, not only by sender_id,
        because a sender_id is reused after its owner leaves the room. The
        ufrag is a random name that ICE creates for each connection.

        Args:
            stream: Stream opened by _open_stream().
            room_id: The room.
            my_id: Our own sender_id.
            on_offer: Called with (sender_id, offer) for every new offer.
        """
        seen_offers: dict[int, str] = {}  # sender_id -> ufrag of last offer
        try:
            async for line in stream.content:
                if line.strip() in (b"event: put", b"event: patch"):
                    data = await self._request(
                        "GET", f"rooms/{room_id}/signals/m{my_id}")
                    for key, payload in (data or {}).items():
                        if not key.startswith("m") or not isinstance(payload, dict):
                            continue
                        from_id = int(key[1:])
                        offer = payload.get("offer")
                        if offer and seen_offers.get(from_id) != offer["ufrag"]:
                            seen_offers[from_id] = offer["ufrag"]
                            on_offer(from_id, self._deserialize_signal(offer))
        except (aiohttp.ClientError, SignalingError) as error:
            print(f"Offer listener stopped: {error!r}")
        finally:
            stream.close()

    async def _request_with_etag(self, path: str) -> tuple[dict | None, str]:
        """Read a node together with its version tag.

        Args:
            path: The node to read.

        Returns:
            The decoded JSON (None if the node is empty) and the ETag.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        try:
            async with self._get_session().get(
                self._url(path),
                headers={"X-Firebase-ETag": "true"},
                timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            ) as reply:
                reply.raise_for_status()
                etag = reply.headers.get("ETag", "")
                return await reply.json(), etag
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise SignalingError("Firebase request failed.") from error

    async def _conditional_put(
        self, path: str, body: dict | None, etag: str
    ) -> int:
        """Write a node only if nobody has changed it since we read it.

        Args:
            path: The node to write.
            body: The new content, or None to delete the node.
            etag: Version tag returned by _request_with_etag().

        Returns:
            200 if the node was written, 412 if it had changed.

        Raises:
            SignalingError: Firebase cannot be reached.
        """
        try:
            async with self._get_session().put(
                self._url(path),
                # Not json=body: aiohttp sends nothing at all for json=None,
                # but Firebase needs the text "null".
                data=json.dumps(body),
                headers={"If-Match": etag, "Content-Type": "application/json"},
                timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            ) as reply:
                if reply.status == 412:
                    return 412
                reply.raise_for_status()
                return reply.status
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise SignalingError("Firebase request failed.") from error

    async def _request(self, method: str, path: str, body: dict | None = None):
        """Send one REST request.

        Args:
            method: "GET", "PUT" or "DELETE".
            path: The node to access.
            body: JSON content, only for "PUT".

        Returns:
            The decoded JSON reply (None if the node is empty).

        Raises:
            SignalingError: Firebase cannot be reached or refuses the request.
        """
        try:
            async with self._get_session().request(
                method,
                self._url(path),
                json=body,
                timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            ) as reply:
                reply.raise_for_status()
                return await reply.json()
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise SignalingError("Firebase request failed.") from error

    def _get_session(self) -> aiohttp.ClientSession:
        """Return the shared HTTP session, creating it if needed."""
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    def _url(self, path: str) -> str:
        """Build a REST URL; Firebase requires the ".json" suffix."""
        return f"{self._base_url}/{path}.json"

    @staticmethod
    def _parse_members(data: dict) -> list[Member]:
        """Convert Firebase member dict into a sorted list of Members."""
        return sorted(
            (Member(int(key[1:]), value["name"])
             for key, value in data.items()),
            key=lambda member: member.sender_id,
        )

    @staticmethod
    def _serialize_signal(desc: SignalDescription) -> dict:
        """Convert an offer or answer into a dict that can become JSON."""
        return {
            "ufrag": desc.ufrag,
            "password": desc.password,
            "candidates": desc.candidates,
            "nat_type": desc.nat_type,
        }

    @staticmethod
    def _deserialize_signal(data: dict) -> SignalDescription:
        """Convert a dict read from Firebase back into an offer or answer.

        Firebase does not store empty lists, so "candidates" may be missing.
        """
        return SignalDescription(
            ufrag=data["ufrag"],
            password=data["password"],
            candidates=list(data.get("candidates") or []),
            nat_type=data.get("nat_type", "unknown"),
        )

    async def publish_failure(self, room_id: str, from_id: int, to_id: int,
                              ufrag: str, reason: str) -> None:
        """Tell a peer why our connection attempt to it failed."""
        await self._request(
            "PUT", f"rooms/{room_id}/failures/m{to_id}/m{from_id}",
            {"ufrag": ufrag, "reason": reason})

    async def get_failure(self, room_id: str, my_id: int, peer_id: int,
                          ufrag: str) -> str:
        """Return the reason reported by a peer, or "" if there is none."""
        data = await self._request(
            "GET", f"rooms/{room_id}/failures/m{my_id}/m{peer_id}")
        # ufrag check: ignore a report left by an earlier owner of this ID.
        if data and data.get("ufrag") == ufrag:
            return data.get("reason", "")
        return ""