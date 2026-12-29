"""Tests for MainWindow dialogs running on a real qasync event loop."""
import asyncio
import os
import sys
from unittest.mock import AsyncMock, Mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import qasync
from PyQt6.QtWidgets import QApplication, QDialogButtonBox, QListWidget

from app.models import Member, MonitorInfo, Room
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
