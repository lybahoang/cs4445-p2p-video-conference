"""Finds out which connected peers are still there (UC3).

UDP has no "connection closed" message like TCP. If a peer disappears, we
simply stop receiving packets. This service therefore uses two methods:

* LEAVE: a peer that leaves normally says so. UDP may lose packets, so the
  message is sent 3 times.
* PING/PONG: every 2 seconds we send a PING and the peer replies with a PONG.
  If nothing at all arrives from a peer for 6 seconds, it has crashed or lost
  its network.
"""
import asyncio
import time
from typing import Callable

from app.config import (LEAVE_REPEAT_INTERVAL, LEAVE_REPEATS, PEER_TIMEOUT,
                        PING_INTERVAL)
from app.protocol.packet import Packet, PacketType
from app.protocol.packet_router import PacketRouter


class PresenceService:
    """Watches the connected peers and announces our own departure."""

    def __init__(
        self,
        router: PacketRouter,
        on_leave: Callable[[int], None],
        on_timeout: Callable[[int], None],
    ) -> None:
        """Register for the packets that this service handles.

        Args:
            router: Used to send and receive packets.
            on_leave: Called with the sender_id of a peer that said LEAVE.
            on_timeout: Called with the sender_id of a peer that went silent.
        """
        self._router = router
        self._on_leave = on_leave
        self._on_timeout = on_timeout
        self._last_seen: dict[int, float] = {}  # sender_id -> monotonic time
        self._watchers: dict[int, asyncio.Task] = {}  # by sender_id
        self._ping_task: asyncio.Task | None = None
        self._pong_tasks: set[asyncio.Task] = set()
        router.on_any_packet = self._handle_any_packet
        router.register(PacketType.PING, self._handle_ping)
        router.register(PacketType.LEAVE, self._handle_leave)
        # PONG needs no handler: its arrival alone proves the peer is alive.

    @property
    def watched_ids(self) -> list[int]:
        """The sender_ids of all peers that are connected at the moment."""
        return list(self._watchers)

    def watch(self, peer_id: int) -> None:
        """Start watching a peer that has just been connected.

        Args:
            peer_id: sender_id of the peer.
        """
        self.unwatch(peer_id)  # the sender_id may have had another owner
        self._last_seen[peer_id] = time.monotonic()
        self._watchers[peer_id] = asyncio.create_task(
            self._wait_for_silence(peer_id))
        if not self._ping_task:
            self._ping_task = asyncio.create_task(self._send_pings())

    def unwatch(self, peer_id: int) -> None:
        """Stop watching a peer. Does nothing if it is not watched.

        Args:
            peer_id: sender_id of the peer.
        """
        self._last_seen.pop(peer_id, None)
        watcher = self._watchers.pop(peer_id, None)
        if watcher:
            watcher.cancel()

    async def announce_leave(self) -> None:
        """Tell every watched peer that we are leaving, then stop watching.

        This is UC3 step 5. It must run before the connections are closed.
        """
        peer_ids = list(self._watchers)
        for peer_id in peer_ids:
            self.unwatch(peer_id)
        if self._ping_task:
            self._ping_task.cancel()
            self._ping_task = None
        if not peer_ids:
            return
        # One packet object, so that all copies have the same seq.
        packet = self._router.new_packet(PacketType.LEAVE)
        for attempt in range(LEAVE_REPEATS):
            if attempt:
                # A short pause: packets sent at the same instant are often
                # lost together.
                await asyncio.sleep(LEAVE_REPEAT_INTERVAL)
            for peer_id in peer_ids:
                await self._router.send(peer_id, packet)

    async def _send_pings(self) -> None:
        """Send a PING to every watched peer every PING_INTERVAL seconds."""
        while True:
            packet = self._router.new_packet(PacketType.PING)
            for peer_id in list(self._watchers):
                await self._router.send(peer_id, packet)
            await asyncio.sleep(PING_INTERVAL)

    async def _wait_for_silence(self, peer_id: int) -> None:
        """Wait until a peer has been silent for PEER_TIMEOUT, then report it.

        Each packet moves the deadline, so we sleep until the current
        deadline and then check whether it has moved in the meantime.

        Args:
            peer_id: sender_id of the peer.
        """
        while True:
            deadline = self._last_seen[peer_id] + PEER_TIMEOUT
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(remaining)
        # Remove ourselves first, so that unwatch() does not cancel this task.
        del self._watchers[peer_id]
        self._on_timeout(peer_id)

    def _handle_any_packet(self, peer_id: int) -> None:
        """Remember that a peer is alive.

        Args:
            peer_id: sender_id of the peer.
        """
        if peer_id in self._last_seen:
            self._last_seen[peer_id] = time.monotonic()

    def _handle_ping(self, peer_id: int, ping: Packet) -> None:
        """Reply to a PING with a PONG that has the same seq and timestamp.

        Args:
            peer_id: sender_id of the peer.
            ping: The packet to answer.
        """
        pong = Packet(PacketType.PONG, self._router.local_id, ping.seq,
                      ping.timestamp)
        # Handlers cannot wait, so a small background task sends the reply.
        # The set keeps a reference until the task has finished.
        task = asyncio.create_task(self._router.send(peer_id, pong))
        self._pong_tasks.add(task)
        task.add_done_callback(self._pong_tasks.discard)

    def _handle_leave(self, peer_id: int, _packet: Packet) -> None:
        """Report a peer that is leaving, once.

        Args:
            peer_id: sender_id of the peer.
        """
        if peer_id in self._watchers:  # False for the repeated copies
            self.unwatch(peer_id)
            self._on_leave(peer_id)
