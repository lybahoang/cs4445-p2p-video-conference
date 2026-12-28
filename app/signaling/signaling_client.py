"""Reads and writes rooms through the Firebase Realtime Database REST API.

Only signaling data goes through here, never chat or media (BR5).

Database layout:
    rooms/<room_id> = {title, created_at, members: {m1: {name}}}
Member keys start with "m" because Firebase turns numeric keys into arrays.
"""
import asyncio
import uuid
from typing import Callable

import aiohttp

from app.config import REQUEST_TIMEOUT
from app.models import Member, Room

MembersCallback = Callable[[list[Member]], None]


class SignalingError(Exception):
    """Firebase could not be reached or rejected a request."""


class SignalingClient:
    """The only class in the project that knows about Firebase."""

    def __init__(self, database_url: str) -> None:
        """Store the database URL. The HTTP session is created on first use."""
        self._base_url = database_url
        self._session: aiohttp.ClientSession | None = None
        self._listener: asyncio.Task | None = None  # background member watcher

    def generate_room_id(self) -> str:
        """Return a new random ID (32 hex characters), unique in practice."""
        return uuid.uuid4().hex

    async def create_room(self, room: Room, creator: Member) -> None:
        """Write the room and its first member in one request.

        Args:
            room: the room to create.
            creator: the first member.

        Raises:
            SignalingError: if the write fails or times out.
        """
        await self._request("PUT", f"rooms/{room.room_id}", {
            "title": room.title,
            "created_at": {".sv": "timestamp"},  # filled in by the server
            "members": {f"m{creator.sender_id}": {"name": creator.name}},
        })

    async def delete_room(self, room_id: str) -> None:
        """Remove a room. Used to clean up after a failed creation (E1)."""
        await self._request("DELETE", f"rooms/{room_id}")

    async def subscribe_members(self, room_id: str,
                                on_change: MembersCallback) -> None:
        """Watch the member list and call `on_change` whenever it changes.

        Firebase keeps the HTTP connection open and pushes events over it
        (Server-Sent Events). This method returns once the connection is open;
        reading continues in a background task.

        Raises:
            SignalingError: if the connection cannot be opened.
        """
        try:
            stream = await asyncio.wait_for(
                self._get_session().get(
                    self._url(f"rooms/{room_id}/members"),
                    headers={"Accept": "text/event-stream"},
                    # No total limit: this connection is meant to stay open.
                    timeout=aiohttp.ClientTimeout(total=None)),
                REQUEST_TIMEOUT)
            stream.raise_for_status()
        except (aiohttp.ClientError, asyncio.TimeoutError) as error:
            raise SignalingError("Cannot listen for members.") from error
        self._listener = asyncio.create_task(
            self._listen(stream, room_id, on_change))

    async def close(self) -> None:
        """Stop listening and close the network session."""
        if self._listener:
            self._listener.cancel()
            await asyncio.gather(self._listener, return_exceptions=True)
        if self._session:
            await self._session.close()

    async def _listen(self, stream: aiohttp.ClientResponse, room_id: str,
                      on_change: MembersCallback) -> None:
        """Read events; on each data change, fetch the full member list.

        Re-fetching is simpler than merging partial updates, and the list is
        tiny (at most 5 entries). Automatic reconnection is not handled yet.
        """
        try:
            async for line in stream.content:
                if line.strip() in (b"event: put", b"event: patch"):
                    data = await self._request("GET", f"rooms/{room_id}/members")
                    on_change(sorted(
                        (Member(int(key[1:]), value["name"])
                         for key, value in (data or {}).items()),
                        key=lambda member: member.sender_id))
        except (aiohttp.ClientError, SignalingError) as error:
            print(f"Member listener stopped: {error!r}")
        finally:
            stream.close()

    async def _request(self, method: str, path: str, body: dict | None = None):
        """Send one REST request and return the decoded JSON reply.

        Raises:
            SignalingError: on network failure, timeout or HTTP error status.
        """
        try:
            async with self._get_session().request(
                    method, self._url(path), json=body,
                    timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)) as reply:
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
