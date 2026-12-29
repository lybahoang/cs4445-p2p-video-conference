"""Tells the other peers which of our media are switched on.

A MEDIA_STATE packet has a 1-byte payload in which each bit is one switch:

    bit 0 = microphone, bit 1 = camera, bit 2 = screen sharing

It is sent after every change and again every 2 seconds. A lost packet
therefore needs no ACK: the next one corrects the state.

Camera, microphone and screen sharing share this one service, because they
share the one byte.
"""
import asyncio
from enum import IntFlag
from typing import Callable

from app.config import MEDIA_STATE_INTERVAL
from app.protocol.packet import Packet, PacketType, is_newer
from app.protocol.packet_router import PacketRouter


class Media(IntFlag):
    """The bits of the MEDIA_STATE payload."""
    NONE = 0
    MIC = 1
    CAMERA = 2
    SCREEN = 4


# Called with (sender_id, media that are on, timestamp of the packet).
StateListener = Callable[[int, Media, int], None]


class MediaStateService:
    """Sends our own media state and receives the state of the others."""

    def __init__(
        self, router: PacketRouter, get_peer_ids: Callable[[], list[int]]
    ) -> None:
        """Register for MEDIA_STATE packets.

        Args:
            router: Used to send and receive packets.
            get_peer_ids: Returns the sender_ids of all connected peers.
        """
        self._router = router
        self._get_peer_ids = get_peer_ids
        self._local = Media.NONE
        self._last_seq: dict[int, int] = {}  # by sender_id
        self._listeners: list[StateListener] = []
        self._task: asyncio.Task | None = None
        router.register(PacketType.MEDIA_STATE, self._handle_state)

    def add_listener(self, listener: StateListener) -> None:
        """Choose a function to call for every state received from a peer.

        Args:
            listener: Called with (sender_id, media, timestamp).
        """
        self._listeners.append(listener)

    def start(self) -> None:
        """Begin the periodic packets. Called when we enter a room."""
        if not self._task:
            self._task = asyncio.create_task(self._send_periodically())

    def stop(self) -> None:
        """Stop the periodic packets and forget everything about the room."""
        if self._task:
            self._task.cancel()
            self._task = None
        self._local = Media.NONE
        self._last_seq.clear()

    def forget(self, peer_id: int) -> None:
        """Forget a peer that left; its sender_id may get a new owner.

        Args:
            peer_id: sender_id of the peer.
        """
        self._last_seq.pop(peer_id, None)

    async def set_local(self, media: Media, enabled: bool) -> None:
        """Switch one of our media on or off and tell everybody at once.

        Args:
            media: Which one.
            enabled: True if it is now on.
        """
        if enabled:
            self._local |= media
        else:
            self._local &= ~media
        await self._send()

    async def _send(self) -> None:
        """Send the current state to every connected peer."""
        packet = self._router.new_packet(
            PacketType.MEDIA_STATE, bytes([self._local]))
        for peer_id in self._get_peer_ids():
            await self._router.send(peer_id, packet)

    async def _send_periodically(self) -> None:
        """Repeat the state every MEDIA_STATE_INTERVAL seconds."""
        while True:
            await self._send()
            await asyncio.sleep(MEDIA_STATE_INTERVAL)

    def _handle_state(self, peer_id: int, packet: Packet) -> None:
        """Pass on a received state unless a newer one was already seen.

        Args:
            peer_id: sender_id of the peer.
            packet: The MEDIA_STATE packet.
        """
        last = self._last_seq.get(peer_id)
        if len(packet.payload) != 1 or (
                last is not None and not is_newer(packet.seq, last, 16)):
            return
        self._last_seq[peer_id] = packet.seq
        media = Media(packet.payload[0] & 0b111)
        for listener in self._listeners:
            listener(peer_id, media, packet.timestamp)
