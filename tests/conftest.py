"""Shared by all tests: no test may use the real microphone or speaker."""
import pytest

from app.services import audio_service


class FakeStream:
    """Stands in for a microphone or a speaker of sounddevice."""

    opened: list["FakeStream"] = []  # every stream of the current test

    def __init__(self, callback, **settings) -> None:
        """Remember how the stream was opened."""
        self.callback, self.settings = callback, settings
        self.running = False
        FakeStream.opened.append(self)

    def start(self) -> None:
        """Pretend to start the hardware."""
        self.running = True

    def close(self) -> None:
        """Pretend to turn the hardware off."""
        self.running = False


class FakeMicrophone(FakeStream):
    """The test calls callback() to say something."""


class FakeSpeaker(FakeStream):
    """The test calls callback() to hear the next 20 ms."""


@pytest.fixture(autouse=True)
def fake_sound_hardware(monkeypatch):
    """Replace the hardware in every test."""
    FakeStream.opened = []
    monkeypatch.setattr(audio_service.sd, "InputStream", FakeMicrophone)
    monkeypatch.setattr(audio_service.sd, "OutputStream", FakeSpeaker)
