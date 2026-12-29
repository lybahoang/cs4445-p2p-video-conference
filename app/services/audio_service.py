"""Sends our voice to the others and plays their voices (UC5).

    sending:    microphone -> 20 ms piece -> packet -> every peer
    receiving:  packet -> AudioQueue of that person -> mix -> speaker

One piece is 320 numbers. Each number says how strong the sound was at one
moment and takes 2 bytes, so a piece is 640 bytes and fits into one packet.
We send it without compression.

We use the library sounddevice for the microphone and the speaker. It calls one
of our functions each time the microphone has 20 ms ready, and another one each
time the speaker needs 20 ms. These calls come from its own threads, not from
the event loop, so we have to be careful with data that both sides use.
"""
import asyncio
import csv
import threading
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import numpy as np
import sounddevice as sd

from app.config import (AUDIO_CLOSE_TIMEOUT, AUDIO_METRICS_CSV_PATH,
                        AUDIO_PIECE_SAMPLES, AUDIO_SAMPLE_RATE,
                        MICROPHONE_TIMEOUT)
from app.protocol.packet import Packet, PacketType, current_timestamp
from app.protocol.packet_router import PacketRouter
from app.services.audio_queue import AudioQueue
from app.services.media_state_service import Media, MediaStateService

PIECE_BYTES = AUDIO_PIECE_SAMPLES * 2  # 2 bytes per number
LOUDEST = 32767  # the biggest number that fits into 2 bytes


class MicrophoneError(Exception):
    """The microphone cannot be opened."""


@dataclass(frozen=True)
class AudioMetric:
    """How well we heard one person. One row in the CSV file."""
    timestamp: str
    local_sender_id: int
    remote_sender_id: int
    pieces_played: int
    pieces_lost: int     # never arrived
    pieces_late: int     # came too late, or skipped to catch up
    round_trip_ms: str   # average time to the peer and back


class AudioService:
    """Our microphone, our speaker and one queue per person."""

    def __init__(
        self,
        router: PacketRouter,
        media_state: MediaStateService,
        get_peer_ids: Callable[[], list[int]],
    ) -> None:
        """Register for the packets we need. The microphone stays off.

        Args:
            router: Used to send and receive packets.
            media_state: Tells the others whether our microphone is on.
            get_peer_ids: Returns the sender_ids of all connected peers.
        """
        self._router = router
        self._media_state = media_state
        self._get_peer_ids = get_peer_ids
        self._in_room = False
        self._microphone: sd.InputStream | None = None
        self._speaker: sd.OutputStream | None = None
        self._send_task: asyncio.Task | None = None
        # opening & closing takes a moment -> only one at a time
        self._switching = asyncio.Lock()
        self._queues: dict[int, AudioQueue] = {}  # by sender_id
        # the network adds pieces while the speaker's thread takes them out
        self._queues_lock = threading.Lock()
        self._round_trips: dict[int, list[int]] = {}  # by sender_id, in ms
        self._metrics: list[AudioMetric] = []
        self.mic_on_ids: set[int] = set()  # peers whose microphone is on
        # set by the UI
        self.on_change: Callable[[], None] | None = None
        self.on_error: Callable[[str], None] | None = None
        router.register(PacketType.AUDIO, self._handle_audio)
        router.register(PacketType.PONG, self._handle_pong)
        media_state.add_listener(self._handle_media_state)

    @property
    def is_on(self) -> bool:
        """True while our microphone is on."""
        return self._microphone is not None

    # entering and leaving a room

    async def enter_room(self) -> None:
        """Open the speaker, so that we hear the others from the start.

        Our own microphone stays off until the user turns it on (BR1). If the
        speaker doesn't open we still stay in the meeting (E4).
        """
        async with self._switching:
            self._in_room = True
            try:
                self._speaker = await asyncio.to_thread(self._open_speaker)
            except sd.PortAudioError:
                self._report("Could not open the speaker, so you will not "
                             "hear the others.")

    async def leave_room(self) -> None:
        """Turn off our microphone and our speaker."""
        self._in_room = False
        await self.stop()
        async with self._switching:
            speaker, self._speaker = self._speaker, None
            if speaker:
                await self._close(speaker)

    def forget_all(self) -> None:
        """Forget everybody. Called when all connections are closed."""
        # everybody we still know something about
        for peer_id in {*self._queues, *self._round_trips, *self.mic_on_ids}:
            self.forget(peer_id)

    def forget(self, peer_id: int) -> None:
        """Forget a peer that left; its sender_id may get a new owner.

        The numbers about this peer are kept for the report.

        Args:
            peer_id: sender_id of the peer.
        """
        with self._queues_lock:
            queue = self._queues.pop(peer_id, None)
        trips = self._round_trips.pop(peer_id, [])
        self.mic_on_ids.discard(peer_id)
        if queue:
            self._metrics.append(AudioMetric(
                timestamp=datetime.now(timezone.utc).isoformat(),
                local_sender_id=self._router.local_id,
                remote_sender_id=peer_id,
                pieces_played=queue.played,
                pieces_lost=queue.lost,
                pieces_late=queue.late,
                round_trip_ms=(
                    f"{sum(trips) / len(trips):.1f}" if trips else ""),
            ))

    # sending our voice

    async def start(self) -> None:
        """Turn our microphone on and tell the others.

        Raises:
            MicrophoneError: There is no microphone or we may not use it.
        """
        async with self._switching:
            if self._microphone or not self._in_room:
                return
            recorded: asyncio.Queue[bytes] = asyncio.Queue()
            loop = asyncio.get_running_loop()

            def on_recorded(sound, frames, time_info, status) -> None:
                """Pass 20 ms of sound from sounddevice's thread to our loop.

                Args:
                    sound: The 320 numbers that were just recorded.
                    frames, time_info, status: From sounddevice, not needed.
                """
                loop.call_soon_threadsafe(recorded.put_nowait, sound.tobytes())

            try:
                self._microphone = await asyncio.to_thread(
                    self._open_microphone, on_recorded)
            except sd.PortAudioError as error:
                raise MicrophoneError(
                    "Could not open the microphone. Check that it is plugged "
                    "in and that this app is allowed to use it, then start "
                    "the app again.") from error
            self._send_task = asyncio.create_task(self._send_voice(recorded))
            await self._media_state.set_local(Media.MIC, True)

    async def stop(self) -> None:
        """Turn our microphone off and tell the others.

        No sound is sent while it is off. Does nothing if it is off already.
        """
        async with self._switching:
            if not self._microphone:
                return
            microphone, self._microphone = self._microphone, None
            # _send_voice() calls us too, and a task must not cancel itself
            if self._send_task is not asyncio.current_task():
                self._send_task.cancel()
            await self._close(microphone)
            await self._media_state.set_local(Media.MIC, False)

    async def _send_voice(self, recorded: asyncio.Queue) -> None:
        """Send every recorded piece to everybody (background task).

        Args:
            recorded: The pieces that come from the microphone.
        """
        while True:
            try:
                async with asyncio.timeout(MICROPHONE_TIMEOUT):
                    piece = await recorded.get()
            except TimeoutError:
                break  # no data for 2 seconds -> probably unplugged (E2)
            packet = self._router.new_packet(PacketType.AUDIO, piece)
            for peer_id in self._get_peer_ids():
                await self._router.send(peer_id, packet)
        await self.stop()
        self._report("The microphone has stopped working.")

    # hearing the others

    def _handle_audio(self, peer_id: int, packet: Packet) -> None:
        """Put a received piece into the queue of the person who sent it.

        Without an open speaker we ignore it. That is the case while we are
        still joining and after we have left.

        Args:
            peer_id: sender_id of the peer.
            packet: The AUDIO packet.
        """
        if not self._speaker or len(packet.payload) != PIECE_BYTES:
            return
        with self._queues_lock:
            self._queues.setdefault(peer_id, AudioQueue()).add(packet)

    def _on_play(self, sound, frames, time_info, status) -> None:
        """Fill in the next 20 ms. sounddevice calls this in its own thread.

        Args:
            sound: Empty array. What we write into it comes out of the speaker.
            frames, time_info, status: From sounddevice, not needed.
        """
        sound[:, 0] = self._mix()

    def _mix(self) -> np.ndarray:
        """Take one piece from every person and add them together.

        When two people talk at the same time, the sound is the sum of both.
        The sum can be bigger than the speaker accepts, and cutting off the
        top would make it crackle. So if it is too loud, we turn the whole
        20 ms down until it fits (A2).

        Returns:
            The next 20 ms for the speaker. All zeros means silence.
        """
        # int32, because the sum may not fit into int16
        mix = np.zeros(AUDIO_PIECE_SAMPLES, dtype=np.int32)
        with self._queues_lock:
            for queue in self._queues.values():
                piece = queue.take()
                if piece:
                    mix += np.frombuffer(piece, dtype=np.int16)
        peak = np.abs(mix).max()
        if peak > LOUDEST:
            mix = mix * (LOUDEST / peak)
        return mix.astype(np.int16)

    # who has the mic on & how good the connection is

    def _handle_media_state(
        self, peer_id: int, media: Media, _timestamp: int
    ) -> None:
        """Remember who has the microphone on, so the UI can show it.

        Args:
            peer_id: sender_id of the peer.
            media: What the peer has switched on.
        """
        is_on = Media.MIC in media
        if is_on == (peer_id in self.mic_on_ids):
            return  # nothing new, the status repeats every 2 seconds
        if is_on:
            self.mic_on_ids.add(peer_id)
        else:
            self.mic_on_ids.discard(peer_id)
        if self.on_change:
            self.on_change()

    def _handle_pong(self, peer_id: int, pong: Packet) -> None:
        """Measure the round trip time.

        A PONG brings back the time at which we sent the PING. Both times come
        from our own clock, so it doesn't matter if the peer's clock is wrong.

        Args:
            peer_id: sender_id of the peer.
            pong: The answer to our PING.
        """
        trip = (current_timestamp() - pong.timestamp) % 2**32
        self._round_trips.setdefault(peer_id, []).append(trip)

    def _report(self, message: str) -> None:
        """Show a problem to the user.

        Args:
            message: Text for the user.
        """
        if self.on_error:
            self.on_error(message)

    def export_metrics(self, filepath: str = AUDIO_METRICS_CSV_PATH) -> None:
        """Add one row per person to the CSV file. Older rows stay.

        Args:
            filepath: The CSV file.
        """
        if not self._metrics:
            return
        is_new = not Path(filepath).exists()
        try:
            with open(filepath, "a", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(
                    file, [field.name for field in fields(AudioMetric)])
                if is_new:
                    writer.writeheader()
                writer.writerows(asdict(metric) for metric in self._metrics)
        except OSError as error:
            # for example, the file is still open in Excel
            print(f"Could not save {filepath}: {error}")
            return
        self._metrics.clear()

    # hardware, runs in a worker thread because opening can take a moment

    @staticmethod
    def _open_microphone(on_recorded: Callable) -> sd.InputStream:
        """Start recording from the default microphone.

        Args:
            on_recorded: Called with every 20 ms of sound.

        Returns:
            The running microphone.
        """
        microphone = sd.InputStream(
            samplerate=AUDIO_SAMPLE_RATE, blocksize=AUDIO_PIECE_SAMPLES,
            channels=1, dtype="int16", latency="low", callback=on_recorded)
        microphone.start()
        return microphone

    def _open_speaker(self) -> sd.OutputStream:
        """Start playing on the default speaker.

        Returns:
            The running speaker.
        """
        speaker = sd.OutputStream(
            samplerate=AUDIO_SAMPLE_RATE, blocksize=AUDIO_PIECE_SAMPLES,
            channels=1, dtype="int16", latency="low", callback=self._on_play)
        speaker.start()
        return speaker

    @staticmethod
    async def _close(stream: sd.InputStream | sd.OutputStream) -> None:
        """Close the microphone or the speaker, but don't wait forever.

        If the sound driver hangs, the user must still be able to leave.

        Args:
            stream: The microphone or the speaker.
        """
        closing = asyncio.create_task(asyncio.to_thread(stream.close))
        await asyncio.wait({closing}, timeout=AUDIO_CLOSE_TIMEOUT)
