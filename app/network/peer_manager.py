"""Manages direct UDP P2P connections using ICE and STUN (aioice).

No media or chat passes through Firebase (BR5).
"""
import asyncio
import csv
import time
from datetime import datetime, timezone

import aioice

from app.config import ICE_TIMEOUT, METRICS_CSV_PATH, STUN_SERVER
from app.models import (ConnectionMetric, Member, PeerState, PeerStatus,
                        SignalDescription)
from app.signaling.signaling_client import SignalingClient, SignalingError


class PeerManager:
    """Creates, tracks, and closes ICE connections to remote peers."""

    def __init__(self, stun_server: tuple[str, int] = STUN_SERVER) -> None:
        """Store STUN configuration and initialize connection tracking."""
        self._stun_server = stun_server
        self._connections: dict[int, aioice.Connection] = {}
        self._metrics: list[ConnectionMetric] = []

    async def connect_as_joiner(
        self,
        room_id: str,
        local_id: int,
        remote_member: Member,
        signaling: SignalingClient,
        timeout: float = ICE_TIMEOUT,
    ) -> PeerState:
        """Establish an ICE connection as the controlling peer (BR4).

        Gathers candidates, publishes an offer, waits for the answer, and
        runs UDP hole punching within `timeout` seconds.
        """
        started = time.monotonic()
        conn = aioice.Connection(
            ice_controlling=True,  # BR4: joiner is always controlling
            stun_server=self._stun_server,
        )
        try:
            deadline = started + timeout
            await asyncio.wait_for(conn.gather_candidates(), timeout)
            offer = self._local_description(conn)
            await signaling.publish_offer(
                room_id, local_id, remote_member.sender_id, offer)

            remaining = max(0.1, deadline - time.monotonic())
            answer = await signaling.wait_for_answer(
                room_id, local_id, remote_member.sender_id, remaining)
            await self._apply_remote_description(conn, answer)

            remaining = max(0.1, deadline - time.monotonic())
            await asyncio.wait_for(conn.connect(), remaining)

            await self._store_connection(remote_member.sender_id, conn)
            cand_type = self._selected_candidate_type(conn)
            elapsed_ms = (time.monotonic() - started) * 1000
            self._record_metric(
                room_id, local_id, remote_member.sender_id,
                elapsed_ms, "success", "", cand_type)
            return PeerState(
                member=remote_member,
                status=PeerStatus.CONNECTED,
                candidate_type=cand_type,
            )
        except SignalingError:
            # Propagate signaling failure so controller can execute E4 cleanup.
            await conn.close()
            elapsed_ms = (time.monotonic() - started) * 1000
            self._record_metric(
                room_id, local_id, remote_member.sender_id,
                elapsed_ms, "failed", "Signaling server unreachable", "")
            raise
        except (asyncio.TimeoutError, OSError, ValueError) as error:
            await conn.close()
            reason = (
                "ICE connection timed out"
                if isinstance(error, asyncio.TimeoutError)
                else str(error) or error.__class__.__name__
            )
            elapsed_ms = (time.monotonic() - started) * 1000
            self._record_metric(
                room_id, local_id, remote_member.sender_id,
                elapsed_ms, "failed", reason, "")
            return PeerState(
                member=remote_member,
                status=PeerStatus.FAILED,
                reason=reason,
            )

    async def accept_offer(
        self,
        room_id: str,
        local_id: int,
        remote_id: int,
        offer: SignalDescription,
        signaling: SignalingClient,
        timeout: float = ICE_TIMEOUT,
    ) -> PeerState:
        """Answer an incoming ICE offer as the controlled peer (step 9)."""
        started = time.monotonic()
        conn = aioice.Connection(
            ice_controlling=False,  # existing peer is controlled (BR4)
            stun_server=self._stun_server,
        )
        remote_member = Member(sender_id=remote_id, name=f"Peer {remote_id}")
        try:
            deadline = started + timeout
            await asyncio.wait_for(conn.gather_candidates(), timeout)
            await self._apply_remote_description(conn, offer)
            answer = self._local_description(conn)
            await signaling.publish_answer(
                room_id, local_id, remote_id, answer)

            remaining = max(0.1, deadline - time.monotonic())
            await asyncio.wait_for(conn.connect(), remaining)

            await self._store_connection(remote_id, conn)
            cand_type = self._selected_candidate_type(conn)
            elapsed_ms = (time.monotonic() - started) * 1000
            self._record_metric(
                room_id, local_id, remote_id,
                elapsed_ms, "success", "", cand_type)
            return PeerState(
                member=remote_member,
                status=PeerStatus.CONNECTED,
                candidate_type=cand_type,
            )
        except asyncio.CancelledError:
            await conn.close()  # the peer left, or we are leaving the room
            raise
        except Exception as error:
            await conn.close()
            reason = str(error) or error.__class__.__name__
            elapsed_ms = (time.monotonic() - started) * 1000
            self._record_metric(
                room_id, local_id, remote_id,
                elapsed_ms, "failed", reason, "")
            return PeerState(
                member=remote_member,
                status=PeerStatus.FAILED,
                reason=reason,
            )

    async def close_peer(self, remote_id: int) -> None:
        """Close the connection to one peer, if there is one."""
        conn = self._connections.pop(remote_id, None)
        if conn:
            await conn.close()

    async def close_all(self) -> None:
        """Close every open ICE socket and clear active connections."""
        connections = list(self._connections.values())
        self._connections.clear()
        if connections:
            await asyncio.gather(
                *(conn.close() for conn in connections),
                return_exceptions=True,
            )

    def export_metrics(self, filepath: str = METRICS_CSV_PATH) -> None:
        """Write recorded connection metrics to a CSV file if any exist."""
        if not self._metrics:
            return
        with open(filepath, mode="w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow([
                "timestamp",
                "room_id",
                "local_sender_id",
                "remote_sender_id",
                "connection_time_ms",
                "result",
                "failure_reason",
                "candidate_type",
            ])
            for m in self._metrics:
                writer.writerow([
                    m.timestamp,
                    m.room_id,
                    m.local_sender_id,
                    m.remote_sender_id,
                    f"{m.connection_time_ms:.2f}",
                    m.result,
                    m.failure_reason,
                    m.candidate_type,
                ])

    async def _store_connection(
        self, remote_id: int, conn: aioice.Connection
    ) -> None:
        """Track `conn`, closing any older connection to the same sender_id."""
        old = self._connections.get(remote_id)
        self._connections[remote_id] = conn
        if old:
            await old.close()

    def _record_metric(
        self,
        room_id: str,
        local_id: int,
        remote_id: int,
        elapsed_ms: float,
        result: str,
        reason: str,
        cand_type: str,
    ) -> None:
        """Append one attempt record to the in-memory metrics list."""
        self._metrics.append(ConnectionMetric(
            timestamp=datetime.now(timezone.utc).isoformat(),
            room_id=room_id,
            local_sender_id=local_id,
            remote_sender_id=remote_id,
            connection_time_ms=elapsed_ms,
            result=result,
            failure_reason=reason,
            candidate_type=cand_type,
        ))

    @staticmethod
    def _local_description(conn: aioice.Connection) -> SignalDescription:
        """Extract local ICE credentials and SDP candidate strings."""
        return SignalDescription(
            ufrag=conn.local_username,
            password=conn.local_password,
            candidates=[c.to_sdp() for c in conn.local_candidates],
        )

    @staticmethod
    async def _apply_remote_description(
        conn: aioice.Connection, desc: SignalDescription
    ) -> None:
        """Load remote ICE credentials and candidates into a connection."""
        conn.remote_username = desc.ufrag
        conn.remote_password = desc.password
        for sdp in desc.candidates:
            await conn.add_remote_candidate(aioice.Candidate.from_sdp(sdp))
        await conn.add_remote_candidate(None)  # signal end-of-candidates

    @staticmethod
    def _selected_candidate_type(conn: aioice.Connection) -> str:
        """Return the remote candidate type of the pair that ICE selected.

        "host" means the peer's own address was reached (e.g. same LAN);
        "srflx" or "prflx" means its public NAT address was used. The local
        side of a pair is always "host" in aioice, so it tells us nothing.
        """
        for pair in conn.get_statistics():
            if pair.selected:
                return pair.remote_candidate.type
        return "unknown"
