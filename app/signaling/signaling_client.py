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
"""
import asyncio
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
        """Store the database URL. The HTTP session is created on first use."""
        self._base_url = database_url
        self._session: aiohttp.ClientSession | None = None
        self._listener: asyncio.Task | None = None        # member watcher
        self._offer_listener: asyncio.Task | None = None  # offer watcher

    def generate_room_id(self) -> str:
        """Return a new random ID (32 hex characters), unique in practice."""
        return uuid.uuid4().hex

    async def create_room(self, room: Room, creator: Member) -> None:
        """Write the room and its first member in one request."""
        await self._request("PUT", f"rooms/{room.room_id}", {
            "title": room.title,
            "created_at": {".sv": "timestamp"},
            "members": {f"m{creator.sender_id}": {"name": creator.name}},
        })

    async def delete_room(self, room_id: str) -> None:
        """Remove a room. Used to clean up after a failed creation."""
        await self._request("DELETE", f"rooms/{room_id}")

    async def join_room(
        self, room_id: str, name: str
    ) -> tuple[Room, Member, list[Member]]:
        """Atomically verify the room, check capacity, and register a member.

        Uses Firebase REST ETags (If-Match) to perform a single-transaction
        check-and-register against concurrent joiners (UC2 steps 5-7).

        Raises:
            RoomNotFoundError: if the room does not exist (E2).
            RoomFullError: if the room already has MAX_MEMBERS (E3).
            SignalingError: if Firebase cannot be reached or retries exhaust.
        """
        title = await self._request("GET", f"rooms/{room_id}/title")
        if title is None:
            raise RoomNotFoundError("Room not found")

        for _ in range(TRANSACTION_MAX_RETRIES):
            members_data, etag = await self._request_with_etag(
                f"rooms/{room_id}/members")
            members_map = dict(members_data or {})

            if len(members_map) >= MAX_MEMBERS:
                raise RoomFullError("Room is full")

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
        """Remove one member entry from the room (cleanup for E4/E5)."""
        await self._request("DELETE", f"rooms/{room_id}/members/m{sender_id}")

    async def publish_offer(self, room_id: str, from_id: int, to_id: int,
                            desc: SignalDescription) -> None:
        """Publish an ICE offer from `from_id` addressed to `to_id`."""
        await self._request(
            "PUT",
            f"rooms/{room_id}/signals/m{to_id}/m{from_id}/offer",
            self._serialize_signal(desc),
        )

    async def publish_answer(self, room_id: str, from_id: int, to_id: int,
                             desc: SignalDescription) -> None:
        """Publish an ICE answer from `from_id` back to `to_id`."""
        await self._request(
            "PUT",
            f"rooms/{room_id}/signals/m{to_id}/m{from_id}/answer",
            self._serialize_signal(desc),
        )

    async def wait_for_answer(self, room_id: str, from_id: int, to_id: int,
                              timeout: float) -> SignalDescription:
        """Poll until `to_id` publishes an answer for `from_id`, or timeout."""
        path = f"rooms/{room_id}/signals/m{from_id}/m{to_id}/answer"
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            data = await self._request("GET", path)
            if data:
                return self._deserialize_signal(data)
            if asyncio.get_running_loop().time() >= deadline:
                raise asyncio.TimeoutError("Timed out waiting for ICE answer.")
            await asyncio.sleep(SIGNAL_POLL_INTERVAL)

    async def delete_member_signals(
        self, room_id: str, sender_id: int, peer_ids: list[int] | None = None
    ) -> None:
        """Remove signaling data sent to or created by `sender_id`."""
        await self._request("DELETE", f"rooms/{room_id}/signals/m{sender_id}")
        for peer_id in peer_ids or []:
            await self._request(
                "DELETE",
                f"rooms/{room_id}/signals/m{peer_id}/m{sender_id}")

    async def subscribe_members(self, room_id: str,
                                on_change: MembersCallback) -> None:
        """Watch the member list via Server-Sent Events."""
        stream = await self._open_stream(f"rooms/{room_id}/members")
        self._listener = asyncio.create_task(
            self._listen_members(stream, room_id, on_change))

    async def subscribe_offers(self, room_id: str, my_id: int,
                               on_offer: OfferCallback) -> None:
        """Watch incoming offers addressed to `my_id` via SSE."""
        stream = await self._open_stream(f"rooms/{room_id}/signals/m{my_id}")
        self._offer_listener = asyncio.create_task(
            self._listen_offers(stream, room_id, my_id, on_offer))

    async def close(self) -> None:
        """Stop all listeners and close the network session."""
        for task in (self._listener, self._offer_listener):
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self._listener = None
        self._offer_listener = None
        if self._session:
            await self._session.close()
            self._session = None

    async def _open_stream(self, path: str) -> aiohttp.ClientResponse:
        """Open a long-lived Firebase Server-Sent Events stream."""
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
        """Re-fetch and emit the sorted member list on every data event."""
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
        because a sender_id is reused after its owner leaves the room.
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
        """GET a Firebase node together with its ETag header."""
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

    async def _conditional_put(self, path: str, body: dict, etag: str) -> int:
        """PUT a node only if its server ETag still matches `etag`."""
        try:
            async with self._get_session().put(
                self._url(path),
                json=body,
                headers={"If-Match": etag},
                timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            ) as reply:
                if reply.status == 412:
                    return 412
                reply.raise_for_status()
                return reply.status
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise SignalingError("Firebase request failed.") from error

    async def _request(self, method: str, path: str, body: dict | None = None):
        """Send one REST request and return the decoded JSON reply."""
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
        """Convert a SignalDescription to a JSON-serializable dict."""
        return {
            "ufrag": desc.ufrag,
            "password": desc.password,
            "candidates": desc.candidates,
        }

    @staticmethod
    def _deserialize_signal(data: dict) -> SignalDescription:
        """Convert a Firebase signal dict back into a SignalDescription."""
        return SignalDescription(
            ufrag=data["ufrag"],
            password=data["password"],
            candidates=list(data.get("candidates") or []),
        )
