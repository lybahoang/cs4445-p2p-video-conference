"""Direct UDP connections between peers, built with ICE (library: aioice).

Background, for readers who are new to NAT traversal:

* Most computers sit behind a NAT router, so they have a private address
  (e.g. 192.168.1.5) that other networks cannot reach.
* A "candidate" is one address where a peer might be reachable:
    - host:  the private address of the computer itself;
    - srflx: "server reflexive", the public address of the NAT router, which
             we learn by asking a STUN server "what address do you see?";
    - prflx: "peer reflexive", an address discovered during the checks.
* ICE tries every (local, remote) pair of candidates and keeps one that works.
* While trying, both peers send UDP packets to each other at about the same
  time. Each outgoing packet makes the sender's NAT accept replies from that
  address. This is "UDP hole punching".

ICE needs both peers to know each other's candidates before they can talk
directly, so those are swapped through Firebase first: the "offer" and the
"answer". After that, no media or chat passes through Firebase (BR5).
"""
import asyncio
import time
from dataclasses import replace
from datetime import datetime, timezone
from typing import Callable

import aioice

from app.config import ICE_TIMEOUT, METRICS_CSV_PATH, STUN_SERVER
from app.metrics_csv import append_metrics
from app.network.nat import detect_nat_type
from app.models import (ConnectionMetric, Member, PeerState, PeerStatus,
                        SignalDescription)
from app.signaling.signaling_client import SignalingClient, SignalingError


class PeerManager:
    """Creates, tracks and closes one ICE connection per remote peer."""

    def __init__(
        self, stun_server: tuple[str, int] | None = STUN_SERVER
    ) -> None:
        """Prepare an empty set of connections.

        Args:
            stun_server: (host, port) used to discover our public address, or
                None to use host candidates only (enough on one LAN).
        """
        self._stun_server = stun_server
        self._connections: dict[int, aioice.Connection] = {}  # by sender_id
        self._receivers: dict[int, asyncio.Task] = {}  # by sender_id
        self._metrics: list[ConnectionMetric] = []
        self._nat_type = "unknown"  # our own
        self._remote_nat: dict[int, str] = {}  # by sender_id
        self._nat_task: asyncio.Task | None = None
        # Called with (sender_id, data) for every datagram that arrives.
        # PeerManager does not know what the bytes mean (see PacketRouter).
        self.on_data: Callable[[int, bytes], None] | None = None

    def start_nat_detection(self) -> None:
        """Detect our NAT type in the background, once per run."""
        if self._stun_server and not self._nat_task:
            self._nat_task = asyncio.create_task(self._detect_nat())

    async def _detect_nat(self) -> None:
        self._nat_type = await asyncio.to_thread(detect_nat_type)

    async def _wait_for_nat_type(self) -> None:
        self.start_nat_detection()
        if self._nat_task:
            # shield(): one cancelled attempt must not stop the detection.
            await asyncio.shield(self._nat_task)

    async def connect_as_joiner(
        self,
        room_id: str,
        local_id: int,
        remote_member: Member,
        signaling: SignalingClient,
        timeout: float = ICE_TIMEOUT,
    ) -> PeerState:
        """Connect to one existing participant (UC2 steps 8-10, joiner side).

        Args:
            room_id: Room in which offers and answers are exchanged.
            local_id: Our own sender_id.
            remote_member: The participant to connect to.
            signaling: Used to send the offer and to receive the answer.
            timeout: Seconds allowed for the whole attempt.

        Returns:
            A CONNECTED state, or a FAILED state with the reason. A failed
            peer is a normal result, not an exception, because the other
            connections may still succeed (A2).

        Raises:
            SignalingError: Firebase cannot be reached (E4).
        """
        remote_id = remote_member.sender_id
        self._remote_nat.pop(remote_id, None)
        await self._wait_for_nat_type()
        started = time.monotonic()
        # The two sides of ICE have different roles: the controlling side
        # makes the final choice of candidate pair. BR4: that is the joiner.
        conn = aioice.Connection(
            ice_controlling=True, stun_server=self._stun_server)
        try:
            # One time limit covers every step below. When it expires,
            # asyncio.timeout() stops the current step with TimeoutError.
            async with asyncio.timeout(timeout):
                # Step 8: find our own addresses and send them as an offer.
                await conn.gather_candidates()
                # A previous owner of our sender_id may have left an answer
                # behind. Remove it so that we cannot read it by mistake.
                await signaling.delete_answer(room_id, local_id, remote_id)
                await signaling.publish_offer(
                    room_id, local_id, remote_id, replace(
                        self._local_description(conn),
                        nat_type=self._nat_type))

                # Step 9: the other peer replies with its own addresses.
                answer = await signaling.wait_for_answer(
                    room_id, local_id, remote_id)
                self._remote_nat[remote_id] = answer.nat_type
                await self._apply_remote_description(conn, answer)

                # Step 10: connectivity checks (UDP hole punching).
                await conn.connect()
        except (SignalingError, asyncio.CancelledError) as error:
            # The whole join is ending, so the caller must know: re-raise.
            await conn.close()
            self._record_metric(
                room_id, local_id, remote_id, started, "failed",
                reason=self._failure_reason(error))
            raise
        except (TimeoutError, OSError, ValueError) as error:
            try:
                await signaling.publish_failure(
                    room_id, local_id, remote_id, conn.local_username,
                    self._failure_reason(error))
            except SignalingError:
                pass  # the report is optional
            return await self._finish_failure(
                conn, room_id, local_id, remote_member, started, error)
        return await self._finish_success(
            conn, room_id, local_id, remote_member, started)

    async def accept_offer(
        self,
        room_id: str,
        local_id: int,
        remote_id: int,
        offer: SignalDescription,
        signaling: SignalingClient,
        timeout: float = ICE_TIMEOUT,
    ) -> PeerState:
        """Answer a joiner's offer (UC2 steps 9-10, existing participant side).

        This mirrors connect_as_joiner(). The difference is the order: we
        already have the remote candidates, so we apply them first and then
        send our own back.

        Args:
            room_id: Room in which offers and answers are exchanged.
            local_id: Our own sender_id.
            remote_id: sender_id of the joiner.
            offer: ICE credentials and candidates of the joiner.
            signaling: Used to send the answer.
            timeout: Seconds allowed for the whole attempt.

        Returns:
            A CONNECTED state, or a FAILED state with the reason.
        """
        self._remote_nat[remote_id] = offer.nat_type
        await self._wait_for_nat_type()
        started = time.monotonic()
        remote_member = Member(sender_id=remote_id, name=f"Peer {remote_id}")
        # BR4: the existing participant is the controlled side.
        conn = aioice.Connection(
            ice_controlling=False, stun_server=self._stun_server)
        try:
            async with asyncio.timeout(timeout):
                await conn.gather_candidates()
                await self._apply_remote_description(conn, offer)
                await signaling.publish_answer(
                    room_id, local_id, remote_id, replace(
                        self._local_description(conn),
                        nat_type=self._nat_type))
                await conn.connect()
        except asyncio.CancelledError as error:
            await conn.close()
            reason = self._failure_reason(error)
            if reason == "Remote peer left the room":
                try:
                    reason = await signaling.get_failure(
                        room_id, local_id, remote_id, offer.ufrag) or reason
                except SignalingError:
                    pass
            self._record_metric(
                room_id, local_id, remote_id, started, "failed",
                reason=reason)
            raise
        except Exception as error:
            # This runs in a background task, so nobody would see an
            # exception. Report every problem as a FAILED state instead.
            return await self._finish_failure(
                conn, room_id, local_id, remote_member, started, error)
        return await self._finish_success(
            conn, room_id, local_id, remote_member, started)

    async def close_peer(self, remote_id: int) -> None:
        """Close the connection to one peer, if there is one.

        Args:
            remote_id: sender_id of the peer.
        """
        receiver = self._receivers.pop(remote_id, None)
        if receiver:
            receiver.cancel()
        conn = self._connections.pop(remote_id, None)
        if conn:
            await conn.close()

    async def close_all(self) -> None:
        """Close every open connection, and with it every UDP socket."""
        for receiver in self._receivers.values():
            receiver.cancel()
        self._receivers.clear()
        connections = list(self._connections.values())
        self._connections.clear()
        # return_exceptions=True: one failing close must not stop the others.
        await asyncio.gather(
            *(conn.close() for conn in connections), return_exceptions=True)

    async def send(self, remote_id: int, data: bytes) -> None:
        """Send one UDP datagram to a peer, if it is connected.

        UDP gives no guarantee anyway, so a failed send is treated like a
        lost packet and not reported.

        Args:
            remote_id: sender_id of the peer.
            data: The bytes to send.
        """
        conn = self._connections.get(remote_id)
        if not conn:
            return
        try:
            await conn.send(data)
        except OSError:  # includes ConnectionError
            pass

    async def _receive(self, remote_id: int, conn: aioice.Connection) -> None:
        """Pass on every datagram from one peer (runs in a background task).

        Args:
            remote_id: sender_id of the peer.
            conn: The connection to read from.
        """
        while True:
            try:
                data = await conn.recv()
            except ConnectionError:
                return  # the connection was closed or lost
            if self.on_data:
                self.on_data(remote_id, data)

    def export_metrics(self, filepath: str = METRICS_CSV_PATH) -> None:
        """Append the attempts of this run to the CSV file.

        Args:
            filepath: CSV file; earlier rows are kept.
        """
        append_metrics(filepath, self._metrics)
        self._metrics.clear()  # never write the same attempt twice

    async def _finish_success(
        self, conn: aioice.Connection, room_id: str, local_id: int,
        remote_member: Member, started: float,
    ) -> PeerState:
        """Keep a new connection, record its metric and describe it.

        Args:
            conn: The connection that was just established.
            room_id: Room of the attempt.
            local_id: Our own sender_id.
            remote_member: The peer we connected to.
            started: time.monotonic() value at the start of the attempt.

        Returns:
            The CONNECTED state to show in the UI.
        """
        candidate_type = self._selected_candidate_type(conn)
        self._record_metric(
            room_id, local_id, remote_member.sender_id, started, "success",
            candidate_type=candidate_type)
        await self._store_connection(remote_member.sender_id, conn)
        return PeerState(remote_member, PeerStatus.CONNECTED,
                         candidate_type=candidate_type)

    async def _finish_failure(
        self, conn: aioice.Connection, room_id: str, local_id: int,
        remote_member: Member, started: float, error: Exception,
    ) -> PeerState:
        """Close a failed connection, record its metric and describe it.

        Args:
            conn: The connection that could not be established.
            room_id: Room of the attempt.
            local_id: Our own sender_id.
            remote_member: The peer we could not reach.
            started: time.monotonic() value at the start of the attempt.
            error: What went wrong.

        Returns:
            The FAILED state, including the reason, to show in the UI.
        """
        await conn.close()
        reason = self._failure_reason(error)
        self._record_metric(
            room_id, local_id, remote_member.sender_id, started, "failed",
            reason=reason)
        return PeerState(remote_member, PeerStatus.FAILED, reason=reason)

    async def _store_connection(
        self, remote_id: int, conn: aioice.Connection
    ) -> None:
        """Track a connection, closing any older one to the same sender_id.

        Args:
            remote_id: sender_id of the peer.
            conn: The new connection.
        """
        old = self._connections.get(remote_id)
        old_receiver = self._receivers.get(remote_id)
        self._connections[remote_id] = conn
        self._receivers[remote_id] = asyncio.create_task(
            self._receive(remote_id, conn))
        if old_receiver:
            old_receiver.cancel()
        if old:
            await old.close()

    def _record_metric(
        self, room_id: str, local_id: int, remote_id: int, started: float,
        result: str, reason: str = "", candidate_type: str = "",
    ) -> None:
        """Remember one attempt; export_metrics() writes them all at the end.

        Args:
            room_id: Room of the attempt.
            local_id: Our own sender_id.
            remote_id: sender_id of the peer.
            started: time.monotonic() value at the start of the attempt.
            result: "success" or "failed".
            reason: Why it failed; empty on success.
            candidate_type: Selected candidate type; empty on failure.
        """
        self._metrics.append(ConnectionMetric(
            timestamp=datetime.now(timezone.utc).isoformat(),
            room_id=room_id,
            local_sender_id=local_id,
            remote_sender_id=remote_id,
            connection_time_ms=(time.monotonic() - started) * 1000,
            result=result,
            failure_reason=reason,
            candidate_type=candidate_type,
            local_nat_type=self._nat_type,
            remote_nat_type=self._remote_nat.get(remote_id, "unknown"),
        ))

    @staticmethod
    def _failure_reason(error: BaseException) -> str:
        """Turn an exception into a short text for the UI and the CSV file.

        Args:
            error: The exception that ended the attempt.

        Returns:
            A readable reason, never empty.
        """
        if isinstance(error, SignalingError):
            return "Signaling server unreachable"
        if isinstance(error, TimeoutError):
            return "ICE connection timed out"
        if isinstance(error, asyncio.CancelledError):
            return "Cancelled"
        return str(error) or error.__class__.__name__

    @staticmethod
    def _local_description(conn: aioice.Connection) -> SignalDescription:
        """Collect what the other peer must know to reach us.

        Args:
            conn: A connection that has finished gathering candidates.

        Returns:
            Our ICE credentials and candidates, ready to publish.
        """
        return SignalDescription(
            ufrag=conn.local_username,
            password=conn.local_password,
            candidates=[c.to_sdp() for c in conn.local_candidates],
        )

    @staticmethod
    async def _apply_remote_description(
        conn: aioice.Connection, desc: SignalDescription
    ) -> None:
        """Give the other peer's credentials and candidates to aioice.

        Args:
            conn: Our side of the connection.
            desc: The offer or answer received from the other peer.
        """
        conn.remote_username = desc.ufrag
        conn.remote_password = desc.password
        for sdp in desc.candidates:
            await conn.add_remote_candidate(aioice.Candidate.from_sdp(sdp))
        # None means "there are no more candidates". Without it, aioice would
        # keep waiting for more instead of reporting a failure.
        await conn.add_remote_candidate(None)

    @staticmethod
    def _selected_candidate_type(conn: aioice.Connection) -> str:
        """Return the remote candidate type of the pair that ICE selected.

        "host" means the peer's own address was reached (e.g. same LAN);
        "srflx" or "prflx" means its public NAT address was used. The local
        side of a pair is always "host" in aioice, so it tells us nothing.

        Args:
            conn: An established connection.

        Returns:
            "host", "srflx", "prflx", or "unknown".
        """
        for pair in conn.get_statistics():
            if pair.selected:
                return pair.remote_candidate.type
        return "unknown"
