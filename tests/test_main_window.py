"""Tests for MainWindow dialogs running on a real qasync event loop."""
import asyncio
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import AsyncMock, Mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import qasync
from PyQt6.QtWidgets import (QApplication, QDialogButtonBox, QListWidget,
                             QWIDGETSIZE_MAX)

from app.models import Member, MonitorInfo, Room, ScreenFrame
from app.room.room_controller import RoomController
from app.ui.main_window import MainWindow

MONITORS = [MonitorInfo(1, 1920, 1080), MonitorInfo(2, 2560, 1440)]
ROOM = Room("0" * 32, "Team")
ME = Member(1, "An")


def run_with_qasync(coro_fn):
    """Run one coroutine on a real qasync QEventLoop in offscreen mode."""
    app = QApplication.instance() or QApplication([])
    loop = qasync.QEventLoop(app)
    asyncio.set_event_loop(loop)
    try:
        with loop:
            return loop.run_until_complete(coro_fn())
    finally:
        asyncio.set_event_loop(None)


def make_window():
    """Return (window, controller) inside a room with a fake screen.start()."""
    controller = RoomController(AsyncMock(), AsyncMock())
    controller.room = ROOM
    controller.local_member = ME
    controller.screen.start = AsyncMock(return_value=True)
    win = MainWindow(controller)
    win._enter_room(ROOM.title, ROOM.room_id, [ME], [])
    return win, controller


def capture_uncaught_errors(monkeypatch):
    """Record exceptions routed to sys.excepthook (e.g. from @asyncSlot)."""
    errors: list[tuple] = []
    monkeypatch.setattr(
        sys, "excepthook", lambda exc_type, exc, tb: errors.append((exc_type, exc)))
    return errors


def test_monitor_dialog_ok_starts_chosen_monitor(monkeypatch):
    """Clicking OK reads the selected monitor before WA_DeleteOnClose runs."""
    errors = capture_uncaught_errors(monkeypatch)

    async def scenario():
        win, controller = make_window()
        try:
            win._open_monitor_dialog(MONITORS)
            dialog = win._monitor_dialog
            assert dialog is not None
            picker = dialog.findChild(QListWidget)
            buttons = dialog.findChild(QDialogButtonBox)
            assert picker is not None and buttons is not None
            picker.setCurrentRow(1)
            buttons.button(QDialogButtonBox.StandardButton.Ok).click()
            await asyncio.sleep(0.05)

            assert errors == []
            controller.screen.start.assert_awaited_once_with(2)
            assert win._monitor_dialog is None
            assert win._share_btn.isEnabled() is True
        finally:
            win.close()
            await controller.close()

    run_with_qasync(scenario)


def test_monitor_dialog_cancel_does_not_start(monkeypatch):
    """Clicking Cancel closes the dialog without calling ScreenService.start."""
    errors = capture_uncaught_errors(monkeypatch)

    async def scenario():
        win, controller = make_window()
        try:
            win._open_monitor_dialog(MONITORS)
            dialog = win._monitor_dialog
            assert dialog is not None
            buttons = dialog.findChild(QDialogButtonBox)
            assert buttons is not None
            buttons.button(QDialogButtonBox.StandardButton.Cancel).click()
            await asyncio.sleep(0.05)

            assert errors == []
            controller.screen.start.assert_not_awaited()
            assert win._monitor_dialog is None
            assert win._share_btn.isEnabled() is True
        finally:
            win.close()
            await controller.close()

    run_with_qasync(scenario)


def test_monitor_dialog_unexpected_error_shows_dialog_and_restores_button(
    monkeypatch,
):
    """Unexpected exceptions from start() show an error and re-enable button."""
    errors = capture_uncaught_errors(monkeypatch)

    async def scenario():
        win, controller = make_window()
        controller.screen.start = AsyncMock(
            side_effect=RuntimeError("unexpected failure"))
        shown = Mock()
        win._show_error = shown
        try:
            win._open_monitor_dialog(MONITORS)
            dialog = win._monitor_dialog
            assert dialog is not None
            buttons = dialog.findChild(QDialogButtonBox)
            assert buttons is not None
            buttons.button(QDialogButtonBox.StandardButton.Ok).click()
            await asyncio.sleep(0.05)

            assert errors == []
            shown.assert_called_once()
            assert "unexpected failure" in shown.call_args.args[1]
            assert win._share_btn.isEnabled() is True
        finally:
            win.close()
            await controller.close()

    run_with_qasync(scenario)


def test_remote_screen_uses_default_window_space_and_restores_member_height():
    """Remote screen is at least 700px wide and member height restores on stop."""
    async def scenario():
        win, controller = make_window()
        win._enter_room(ROOM.title, ROOM.room_id, [ME, Member(2, "Binh")], [])
        try:
            win.show()
            QApplication.processEvents()
            assert (win.width(), win.height()) == (1100, 760)

            win._on_sharer_change(2)
            frame = ScreenFrame(1920, 1080, bytes(1920 * 1080 * 3))
            win._on_screen_frame(2, frame)
            QApplication.processEvents()

            assert win._members.maximumHeight() == 110
            pixmap = win._screen_view.pixmap()
            assert not pixmap.isNull()
            assert pixmap.width() >= 700
            assert pixmap.deviceIndependentSize().width() >= 700
            assert pixmap.devicePixelRatio() == win._screen_view.devicePixelRatioF()

            win._on_sharer_change(None)
            QApplication.processEvents()
            assert win._members.maximumHeight() == QWIDGETSIZE_MAX

            win._on_sharer_change(2)
            assert win._members.maximumHeight() == 110
            win._go_home()
            assert win._members.maximumHeight() == QWIDGETSIZE_MAX
        finally:
            win.close()
            await controller.close()

    run_with_qasync(scenario)


def test_screen_display_pixmap_matches_hidpi_device_pixel_ratio():
    """Scaled pixmap matches the widget's DPR under 150% display scaling."""
    script = (
        "from unittest.mock import AsyncMock\n"
        "from PyQt6.QtWidgets import QApplication\n"
        "from app.models import Member, Room, ScreenFrame\n"
        "from app.room.room_controller import RoomController\n"
        "from app.ui.main_window import MainWindow\n"
        "app = QApplication([])\n"
        "controller = RoomController(AsyncMock(), AsyncMock())\n"
        "room = Room('0' * 32, 'Team')\n"
        "me = Member(1, 'An')\n"
        "controller.room = room\n"
        "controller.local_member = me\n"
        "win = MainWindow(controller)\n"
        "win._enter_room(room.title, room.room_id, [me, Member(2, 'Binh')], [])\n"
        "win.show()\n"
        "app.processEvents()\n"
        "win._on_sharer_change(2)\n"
        "win._on_screen_frame(2, ScreenFrame(1920, 1080, bytes(1920 * 1080 * 3)))\n"
        "app.processEvents()\n"
        "assert win._screen_view.devicePixelRatioF() == 1.5\n"
        "pixmap = win._screen_view.pixmap()\n"
        "assert not pixmap.isNull()\n"
        "assert pixmap.devicePixelRatio() == win._screen_view.devicePixelRatioF()\n"
        "assert pixmap.deviceIndependentSize().width() >= 700\n"
        "assert pixmap.width() >= round(700 * 1.5)\n"
        "win.close()\n"
    )
    repo_root = Path(__file__).resolve().parent.parent
    env = {**os.environ, "QT_QPA_PLATFORM": "offscreen", "QT_SCALE_FACTOR": "1.5"}
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
