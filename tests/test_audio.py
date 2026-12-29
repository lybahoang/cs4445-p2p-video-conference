"""Tests for the microphone (UC5). No Internet and no real sound is needed."""
import asyncio
import csv
import threading
from unittest.mock import AsyncMock, Mock

import numpy as np
import pytest

from app.config import AUDIO_MAX_PIECES, AUDIO_PIECE_SAMPLES
from app.protocol.packet import Packet, PacketType, current_timestamp
from app.protocol.packet_router import PacketRouter
from app.services import audio_service
from app.services.audio_queue import AudioQueue
from app.services.audio_service import AudioService, MicrophoneError
from app.services.media_state_service import Media, MediaStateService
from tests.conftest import FakeMicrophone, FakeSpeaker, FakeStream
from tests.test_leave_room import Meeting


def audio(seq: int, payload: bytes = b"", sender_id: int = 1) -> Packet:
    """Build one AUDIO packet. In queue tests the payload can be anything."""
    return Packet(PacketType.AUDIO, sender_id, seq, 0,
                  payload or str(seq).encode())


def tone(value: int) -> np.ndarray:
    """Build 20 ms of sound where every number is `value`."""
    return np.full((AUDIO_PIECE_SAMPLES, 1), value, dtype=np.int16)


def take(queue: AudioQueue, count: int) -> list[bytes | None]:
    """Let the speaker ask `count` times."""
    return [queue.take() for _ in range(count)]


# the queue

def test_we_wait_for_3_pieces_before_we_play():
    """60 ms have to be in the queue first."""
    queue = AudioQueue()
    queue.add(audio(7))
    queue.add(audio(8))
    assert take(queue, 2) == [None, None]
    queue.add(audio(9))
    assert take(queue, 3) == [b"7", b"8", b"9"]


def test_late_piece_still_gets_its_place():
    """8 comes after 9, but before its turn. Nobody hears a difference."""
    queue = AudioQueue()
    for seq in (7, 9, 8):
        queue.add(audio(seq))
    assert take(queue, 3) == [b"7", b"8", b"9"]
    assert (queue.played, queue.lost, queue.late) == (3, 0, 0)


def test_piece_that_missed_its_turn_is_never_played():
    """We play silence for 8. When 8 shows up later we throw it away."""
    queue = AudioQueue()
    for seq in (7, 9, 10):
        queue.add(audio(seq))
    assert take(queue, 2) == [b"7", None]
    queue.add(audio(8))
    assert take(queue, 3) == [b"9", b"10", None]
    assert (queue.played, queue.lost, queue.late) == (3, 0, 1)


def test_lost_piece_is_counted():
    """8 never arrives at all."""
    queue = AudioQueue()
    for seq in (7, 9, 10):
        queue.add(audio(seq))
    assert take(queue, 4) == [b"7", None, b"9", b"10"]
    assert (queue.lost, queue.late) == (1, 0)


def test_turning_the_mic_off_is_not_a_loss():
    """The queue runs empty, then we wait for 3 pieces again."""
    queue = AudioQueue()
    for seq in (0, 1, 2):
        queue.add(audio(seq))
    assert take(queue, 5) == [b"0", b"1", b"2", None, None]
    queue.add(audio(3))
    queue.add(audio(4))
    assert queue.take() is None
    queue.add(audio(5))
    assert take(queue, 3) == [b"3", b"4", b"5"]
    assert (queue.lost, queue.late) == (0, 0)


def test_we_catch_up_after_a_long_pause():
    """Too many pieces at once: only the 3 newest are played."""
    queue = AudioQueue()
    for seq in range(AUDIO_MAX_PIECES + 1):
        queue.add(audio(seq))
    assert take(queue, 4) == [b"8", b"9", b"10", None]
    assert (queue.lost, queue.late) == (0, 8)


def test_the_queue_never_gets_too_long_while_we_play():
    """The delay stays small even if the pause comes in the middle."""
    queue = AudioQueue()
    for seq in range(3):
        queue.add(audio(seq))
    assert queue.take() == b"0"
    for seq in range(3, AUDIO_MAX_PIECES + 2):
        queue.add(audio(seq))
    assert take(queue, 3) == [b"9", b"10", b"11"]


def test_seq_starts_again_from_0():
    """seq has 2 bytes. At 50 pieces per second that takes 22 minutes."""
    queue = AudioQueue()
    for seq in (65534, 0, 65535, 1):
        queue.add(audio(seq))
    queue.take()  # skips 65534, because 4 pieces are waiting
    assert take(queue, 2) == [b"0", b"1"]
    queue.add(audio(65535))
    assert queue.late == 2


# the service

class Person:
    """All sound objects of one participant. `sent` holds (to, packet)."""

    def __init__(self, my_id: int, others: list[int]) -> None:
        """Connect real services to a fake PeerManager."""
        self.sent = []
        manager = AsyncMock()
        manager.send.side_effect = lambda to, data: self.sent.append(
            (to, Packet.decode(data)))
        self.router = PacketRouter(manager)
        self.router.local_id = my_id
        self.audio = AudioService(
            self.router, MediaStateService(self.router, lambda: others),
            lambda: others)
        self.audio.on_change, self.audio.on_error = Mock(), Mock()

    def packets(self, to: int, kind: PacketType) -> list[Packet]:
        """Return the packets of one type sent to one peer."""
        return [p for receiver, p in self.sent
                if receiver == to and p.type == kind]

    def receive(self, packet: Packet) -> None:
        """Pretend that a packet has arrived over UDP."""
        self.router.handle_data(packet.sender_id, packet.encode())

    def hear(self) -> np.ndarray:
        """Return the next 20 ms that come out of the speaker."""
        sound = np.empty((AUDIO_PIECE_SAMPLES, 1), dtype=np.int16)
        self.audio._on_play(sound, AUDIO_PIECE_SAMPLES, None, None)
        return sound


def say(*sounds: np.ndarray) -> None:
    """Speak into the microphone that was opened last."""
    microphone = [s for s in FakeStream.opened
                  if isinstance(s, FakeMicrophone)][-1]
    for sound in sounds:
        microphone.callback(sound, len(sound), None, None)


def test_our_voice_goes_to_every_peer_and_stops_when_the_mic_is_off():
    """Main flow: on, 2 pieces, off."""
    async def scenario():
        me = Person(1, [2, 3])
        await me.audio.enter_room()
        assert not me.audio.is_on  # the mic starts off
        await me.audio.start()
        await me.audio.start()  # a second start changes nothing
        say(tone(5), tone(6))
        await asyncio.sleep(0.01)
        for peer_id in (2, 3):
            packets = me.packets(peer_id, PacketType.AUDIO)
            assert [p.seq for p in packets] == [0, 1]
            assert [p.payload for p in packets] == [
                tone(5).tobytes(), tone(6).tobytes()]
            assert len(packets[0].encode()) == 650
        await me.audio.stop()
        assert not me.audio.is_on
        assert not any(isinstance(s, FakeMicrophone) and s.running
                       for s in FakeStream.opened)
        states = me.packets(2, PacketType.MEDIA_STATE)
        assert [p.payload[0] for p in states] == [Media.MIC, 0]

    asyncio.run(scenario())


def test_the_others_hear_exactly_what_we_said():
    """From one microphone to the other speaker."""
    async def scenario():
        dat, tri = Person(1, [2]), Person(2, [1])
        await dat.audio.enter_room()
        await tri.audio.enter_room()
        await dat.audio.start()
        say(tone(10), tone(20), tone(30))
        await asyncio.sleep(0.01)
        for packet in dat.packets(2, PacketType.AUDIO):
            tri.receive(packet)
        assert [tri.hear()[0, 0] for _ in range(4)] == [10, 20, 30, 0]
        await dat.audio.leave_room()

    asyncio.run(scenario())


def test_two_people_talking_are_added_together():
    """If the sum is too loud, everything gets quieter. Nothing is cut off."""
    me = Person(3, [1, 2])
    asyncio.run(me.audio.enter_room())
    loud = tone(30000)
    loud[0] = 3000
    for seq in range(3):
        me.receive(audio(seq, tone(100).tobytes(), sender_id=1))
        me.receive(audio(seq, tone(20).tobytes(), sender_id=2))
    assert (me.hear() == 120).all()
    for seq in range(3, 6):
        me.receive(audio(seq, loud.tobytes(), sender_id=1))
        me.receive(audio(seq, loud.tobytes(), sender_id=2))
    # 5 pieces are in the queue now: 2 quiet ones, then the loud ones
    sound = [me.hear() for _ in range(3)][-1]
    assert 32766 <= sound[1, 0] <= 32767
    # the first number (3000) is still 10 times smaller than the rest (30000)
    assert abs(sound[0, 0] - 3276) <= 1


def test_wrong_size_is_ignored():
    """Only pieces of exactly 640 bytes are sound."""
    me = Person(2, [1])
    asyncio.run(me.audio.enter_room())
    for seq in range(3):
        me.receive(audio(seq, b"too short"))
    assert not me.hear().any()


def test_e1_no_microphone(monkeypatch):
    """The user stays in the meeting and the others are not told anything."""
    def no_device(**settings):
        raise audio_service.sd.PortAudioError("no device")

    async def scenario():
        me = Person(1, [2])
        await me.audio.enter_room()
        monkeypatch.setattr(audio_service.sd, "InputStream", no_device)
        with pytest.raises(MicrophoneError):
            await me.audio.start()
        assert not me.audio.is_on and not me.sent

    asyncio.run(scenario())


def test_e2_microphone_is_unplugged(monkeypatch):
    """No sound for a while: the mic is turned off and the user is told."""
    monkeypatch.setattr(audio_service, "MICROPHONE_TIMEOUT", 0.02)

    async def scenario():
        me = Person(1, [2])
        await me.audio.enter_room()
        await me.audio.start()
        await asyncio.sleep(0.1)
        assert not me.audio.is_on
        assert me.packets(2, PacketType.MEDIA_STATE)[-1].payload == b"\0"
        me.audio.on_error.assert_called_once()
        await me.audio.start()  # it can be turned on again
        assert me.audio.is_on
        await me.audio.leave_room()

    asyncio.run(scenario())


def test_no_speaker_does_not_stop_the_meeting(monkeypatch):
    """We cannot hear the others, but our microphone still works."""
    monkeypatch.setattr(audio_service.sd, "OutputStream", Mock(
        side_effect=audio_service.sd.PortAudioError("no device")))

    async def scenario():
        me = Person(1, [2])
        await me.audio.enter_room()
        me.audio.on_error.assert_called_once()
        await me.audio.start()
        assert me.audio.is_on
        await me.audio.leave_room()

    asyncio.run(scenario())


def test_leaving_turns_everything_off():
    """After leaving, the microphone cannot be turned on by a late click."""
    async def scenario():
        me = Person(1, [2])
        await me.audio.enter_room()
        await me.audio.start()
        assert [type(s) for s in FakeStream.opened if s.running] == [
            FakeSpeaker, FakeMicrophone]
        await me.audio.leave_room()
        await me.audio.start()
        assert not any(s.running for s in FakeStream.opened)

    asyncio.run(scenario())


def test_room_controller_opens_and_closes_the_sound():
    """The speaker is open while we are in a room, and only then."""
    async def scenario():
        meeting = await Meeting().join()
        audio_part = meeting.controller.audio
        assert [type(s) for s in FakeStream.opened if s.running] == [
            FakeSpeaker]
        await audio_part.start()
        for seq in range(3):
            meeting.peers.on_data(1, audio(seq, tone(9).tobytes()).encode())
        assert (audio_part._mix() == 9).all()
        meeting.receive(1, PacketType.LEAVE)  # An leaves
        assert not audio_part._mix().any()
        meeting.receive(2, PacketType.PONG)
        await meeting.controller.leave_room()
        assert not any(s.running for s in FakeStream.opened)
        assert not audio_part._round_trips  # nothing stays for the next room

        # this one is a normal function, not a coroutine
        meeting.signaling.generate_room_id = Mock(return_value="room")
        await meeting.controller.create_room("Team", "Chi", Mock())
        assert FakeStream.opened[-1].running
        await meeting.controller.leave_room()

    asyncio.run(scenario())


def test_sound_outside_the_meeting_is_ignored():
    """Packets that come too early or too late don't stay in a queue."""
    async def scenario():
        me = Person(1, [2])
        me.receive(audio(0, tone(1).tobytes(), sender_id=2))
        assert not me.audio._queues
        await me.audio.enter_room()
        me.receive(audio(1, tone(1).tobytes(), sender_id=2))
        assert me.audio._queues
        await me.audio.leave_room()
        me.audio.forget_all()
        me.receive(audio(2, tone(1).tobytes(), sender_id=2))
        assert not me.audio._queues

    asyncio.run(scenario())


def test_a_driver_that_hangs_does_not_keep_us_in_the_room(monkeypatch):
    """close() never comes back, but we leave anyway."""
    monkeypatch.setattr(audio_service, "AUDIO_CLOSE_TIMEOUT", 0.01)
    hang = threading.Event()
    monkeypatch.setattr(FakeSpeaker, "close", lambda self: hang.wait(5))

    async def scenario():
        me = Person(1, [2])
        await me.audio.enter_room()
        await asyncio.wait_for(me.audio.leave_room(), 1)
        hang.set()

    asyncio.run(scenario())


def test_ui_is_told_who_has_the_mic_on():
    """Bit 0 of MEDIA_STATE is the microphone."""
    me = Person(1, [2])
    me.receive(Packet(PacketType.MEDIA_STATE, 2, 0, 0, bytes([Media.MIC])))
    assert me.audio.mic_on_ids == {2}
    me.receive(Packet(PacketType.MEDIA_STATE, 2, 1, 0, bytes([Media.MIC])))
    assert me.audio.on_change.call_count == 1  # a repeat changes nothing
    me.receive(Packet(PacketType.MEDIA_STATE, 2, 2, 0, bytes([Media.CAMERA])))
    assert me.audio.mic_on_ids == set()
    assert me.audio.on_change.call_count == 2


def test_numbers_for_the_report(tmp_path):
    """One row per person, and older rows stay in the file."""
    path = tmp_path / "audio.csv"
    for _ in range(2):
        me = Person(1, [2])
        asyncio.run(me.audio.enter_room())
        for seq in (0, 2, 3):
            me.receive(audio(seq, tone(1).tobytes(), sender_id=2))
        for _ in range(4):
            me.hear()
        me.receive(Packet(PacketType.PONG, 2, 0,
                          (current_timestamp() - 40) % 2**32))
        me.audio.forget(2)
        me.audio.export_metrics(str(path))
        me.audio.export_metrics(str(path))  # nothing new to write
        me.audio._metrics = ["x"]
        me.audio.export_metrics(str(tmp_path))  # cannot be written: no crash
    with path.open(newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    assert len(rows) == 2
    assert (rows[0]["pieces_played"], rows[0]["pieces_lost"]) == ("3", "1")
    assert 40 <= float(rows[0]["round_trip_ms"]) < 60
