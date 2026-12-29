"""Sends and tracks the 3-bit MEDIA_STATE flag byte for every peer (UC7).

One MEDIA_STATE packet carries all three media switches in a single byte:
    bit 0 (0x01): microphone
    bit 1 (0x02): camera
    bit 2 (0x04): screen sharing

Why one service owns all three bits:
    If camera, microphone and screen each built their own MEDIA_STATE packet,
    one service could accidentally overwrite another service's bit. Keeping
    the byte here lets teammates add set_microphone() and set_camera() later
    without changing how packets are sent or repeated.

Why packets are repeated every 2 seconds:
    UDP does not guarantee delivery. Sending on every change updates peers
    immediately, sending to each newly connected peer informs late joiners
    right away (UC7 A3), and repeating every MEDIA_STATE_INTERVAL seconds
    corrects any lost packet (UC7 E4).
"""
import asyncio
from typing import Callable

from app.config import MEDIA_STATE_INTERVAL
from app.protocol.fragments import is_newer_seq
from app.protocol.packet import Packet, PacketType
from app.protocol.packet_router import PacketRouter

BIT_MICROPHONE = 1 << 0
BIT_CAMERA = 1 << 1
BIT_SCREEN = 1 << 2

MediaStateListener = Callable[[int, int], None]  # (sender_id, bitmask)


class MediaStateService:
    """Sole sender and receiver of MEDIA_STATE packets for all media features."""

    def __init__(self, router: PacketRouter) -> None:
        """Register for MEDIA_STATE packets on `router`.

        Args:
            router: PacketRouter used to send and receive UDP packets.
        """
        self._router = router
        self._local_bits = 0
        self._peers: set[int] = set()
        self._remote_bits: dict[int, int] = {}
        self._last_seq: dict[int, int] = {}
        self._listeners: list[MediaStateListener] = []
        self._repeat_task: asyncio.Task | None = None
        self._send_tasks: set[asyncio.Task] = set()
        router.register(PacketType.MEDIA_STATE, self._handle_packet)

    @property
    def local_bits(self) -> int:
        """Current 1-byte media state bitmask for the local user."""
        return self._local_bits

    @property
    def is_screen_on(self) -> bool:
        """True if the local screen-sharing bit is currently set."""
        return bool(self._local_bits & BIT_SCREEN)

    def remote_bits(self, peer_id: int) -> int:
        """Return the last known bitmask for a remote peer (0 if unknown).

        Args:
            peer_id: sender_id of the remote peer.

        Returns:
            Bitmask integer from 0 to 255.
        """
        return self._remote_bits.get(peer_id, 0)

    def peers_with(self, bit: int) -> list[int]:
        """Return sender_ids of remote peers that have `bit` turned on.

        Args:
            bit: One of BIT_MICROPHONE, BIT_CAMERA, or BIT_SCREEN.

        Returns:
            Sorted list of matching sender_ids.
        """
        return sorted(
            peer_id for peer_id, bits in self._remote_bits.items()
            if bits & bit
        )

    def add_listener(self, listener: MediaStateListener) -> None:
        """Subscribe to changes in any remote peer's media state bits.

        Args:
            listener: Called with (peer_id, new_bits) when bits change.
        """
        self._listeners.append(listener)

    async def set_screen(self, enabled: bool) -> None:
        """Turn the local screen-sharing bit on or off and broadcast if changed.

        Args:
            enabled: True when sharing starts, False when it stops.
        """
        await self._set_bit(BIT_SCREEN, enabled)

    def add_peer(self, peer_id: int) -> None:
        """Track a newly connected peer and send it our current state.

        Existing state and last_seq for `peer_id` are intentionally preserved:
        packets from the new peer may already have arrived before add_peer()
        runs (state clearing happens on disconnect and incoming offer instead).

        Args:
            peer_id: sender_id of the connected peer.
        """
        self._peers.add(peer_id)
        if not self._repeat_task or self._repeat_task.done():
            self._repeat_task = asyncio.create_task(self._repeat_loop())
        task = asyncio.create_task(self._send_current_to(peer_id))
        self._send_tasks.add(task)
        task.add_done_callback(self._send_tasks.discard)

    def remove_peer(self, peer_id: int) -> None:
        """Stop tracking a peer and clear its remote state and last seq.

        Clearing `last_seq` is required because the next user who takes this
        sender_id starts counting from a different sequence number.

        Args:
            peer_id: sender_id of the peer to forget.
        """
        self._peers.discard(peer_id)
        self._last_seq.pop(peer_id, None)
        previous = self._remote_bits.pop(peer_id, 0)
        if not self._peers and self._repeat_task:
            self._repeat_task.cancel()
            self._repeat_task = None
        if previous:
            self._notify(peer_id, 0)

    async def reset(self) -> None:
        """Stop periodic sending, clear all 3 local bits, and forget all peers.

        Called when leaving a room (before LEAVE packets are sent and again
        after sockets close) so no stale state leaks into the next meeting.
        """
        repeat_task = self._repeat_task
        self._repeat_task = None
        pending = list(self._send_tasks)
        self._send_tasks.clear()
        if repeat_task:
            repeat_task.cancel()
            pending.append(repeat_task)
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        previous_nonzero = [
            peer_id for peer_id, bits in self._remote_bits.items() if bits
        ]
        self._local_bits = 0
        self._peers.clear()
        self._remote_bits.clear()
        self._last_seq.clear()
        for peer_id in previous_nonzero:
            self._notify(peer_id, 0)

    async def _set_bit(self, bit: int, enabled: bool) -> None:
        """Set or clear one flag bit and broadcast only when the byte changes.

        Args:
            bit: Flag mask to change (e.g. BIT_SCREEN).
            enabled: True to set the bit, False to clear it.
        """
        new_bits = (self._local_bits | bit) if enabled else (
            self._local_bits & ~bit
        )
        if new_bits == self._local_bits:
            return
        self._local_bits = new_bits
        await self._broadcast()

    async def _broadcast(self) -> None:
        """Send one fresh MEDIA_STATE packet to every currently tracked peer."""
        peer_ids = list(self._peers)
        if not peer_ids:
            return
        packet = self._router.new_packet(
            PacketType.MEDIA_STATE, bytes([self._local_bits]))
        for peer_id in peer_ids:
            await self._router.send(peer_id, packet)

    async def _send_current_to(self, peer_id: int) -> None:
        """Send the latest local bits to one peer if it is still tracked.

        Building the packet inside the task ensures a state change made right
        after add_peer() is never overwritten by an older snapshot.

        Args:
            peer_id: sender_id of the peer.
        """
        if peer_id not in self._peers:
            return
        packet = self._router.new_packet(
            PacketType.MEDIA_STATE, bytes([self._local_bits]))
        await self._router.send(peer_id, packet)

    async def _repeat_loop(self) -> None:
        """Re-send the local MEDIA_STATE byte every MEDIA_STATE_INTERVAL."""
        while True:
            await asyncio.sleep(MEDIA_STATE_INTERVAL)
            await self._broadcast()

    def _handle_packet(self, peer_id: int, packet: Packet) -> None:
        """Validate, deduplicate, and store an incoming MEDIA_STATE packet.

        Args:
            peer_id: sender_id of the sender.
            packet: Decoded MEDIA_STATE packet.
        """
        if len(packet.payload) != 1:
            return
        last_seq = self._last_seq.get(peer_id)
        if last_seq is not None and not is_newer_seq(packet.seq, last_seq):
            return
        self._last_seq[peer_id] = packet.seq
        new_bits = packet.payload[0]
        old_bits = self._remote_bits.get(peer_id, 0)
        self._remote_bits[peer_id] = new_bits
        if new_bits != old_bits:
            self._notify(peer_id, new_bits)

    def _notify(self, peer_id: int, bits: int) -> None:
        """Inform every registered listener of a remote peer's new bits.

        Args:
            peer_id: sender_id whose bits changed.
            bits: New 1-byte bitmask (0 after removal or reset).
        """
        for listener in list(self._listeners):
            listener(peer_id, bits)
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
