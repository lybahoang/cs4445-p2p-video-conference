"""The window: shows pages and forwards clicks. It never touches the network."""
import asyncio

from PyQt6.QtCore import Qt
from PyQt6.QtGui import QImage, QPixmap
from PyQt6.QtWidgets import (QDialog, QDialogButtonBox, QFormLayout, QLabel,
                             QLineEdit, QListWidget, QMainWindow, QMessageBox,
                             QPushButton, QSizePolicy, QStackedWidget,
                             QVBoxLayout, QWIDGETSIZE_MAX, QWidget)
from qasync import asyncSlot

from app.models import Member, MonitorInfo, PeerState, PeerStatus, ScreenFrame
from app.room.room_controller import AllConnectionsFailedError, RoomController
from app.services.screen_service import AlreadySharingError, ScreenCaptureError
from app.signaling.signaling_client import (RoomFullError, RoomNotFoundError,
                                            SignalingError)


class _ScreenDisplay(QLabel):
    """Displays a remote screen frame scaled to fit while keeping aspect ratio."""

    def __init__(self) -> None:
        """Create an empty dark viewing area that shrinks and grows freely."""
        super().__init__()
        self._pixmap: QPixmap | None = None
        self.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.setMinimumSize(1, 1)
        self.setSizePolicy(
            QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)
        self.setStyleSheet("background-color: #1e1e1e;")

    def set_frame(self, pixmap: QPixmap) -> None:
        """Store and render a new frame scaled to the widget's current size.

        Args:
            pixmap: Decoded image of the remote peer's screen.
        """
        self._pixmap = pixmap
        self._rescale()

    def clear_frame(self) -> None:
        """Discard the current frame and empty the viewing area."""
        self._pixmap = None
        self.clear()

    def resizeEvent(self, event) -> None:
        """Rescale the current frame when the window is resized."""
        self._rescale()
        super().resizeEvent(event)

    def _rescale(self) -> None:
        """Fit the cached pixmap inside this label without distorting it."""
        if self._pixmap is None or self._pixmap.isNull():
            return
        size = self.size()
        if size.width() <= 0 or size.height() <= 0:
            return
        # Scale in physical pixels and set DPR so HiDPI displays (125%/150%
        # on Windows) render sharp pixels instead of upscaling a logical image.
        dpr = self.devicePixelRatioF()
        scaled = self._pixmap.scaled(
            size * dpr,
            Qt.AspectRatioMode.KeepAspectRatio,
            Qt.TransformationMode.SmoothTransformation,
        )
        scaled.setDevicePixelRatio(dpr)
        self.setPixmap(scaled)


class MainWindow(QMainWindow):
    """Four pages: home, create form, join form, and meeting room."""

    def __init__(self, controller: RoomController) -> None:
        """Build the pages and show the home page."""
        super().__init__()
        self._controller = controller
        self._controller.on_removed = self._on_removed
        self._controller.screen.on_sharer_change = self._on_sharer_change
        self._controller.screen.on_frame = self._on_screen_frame
        self._controller.screen.on_error = self._on_screen_error
        self._controller.screen.on_conflict = self._on_screen_conflict
        self._leave_dialog: QMessageBox | None = None
        self._monitor_dialog: QDialog | None = None
        self._ui_tasks: set[asyncio.Task] = set()
        self._active_sharer_id: int | None = None
        self._members_cache: list[Member] = []
        self._peer_states: dict[int, PeerState] = {}
        self.closed = asyncio.Event()  # main.py waits for this
        self.setWindowTitle("P2P Video Conference")
        self.resize(1100, 760)
        self._pages = QStackedWidget()
        self.setCentralWidget(self._pages)
        for page in (
            self._build_home(),
            self._build_create_form(),
            self._build_join_form(),
            self._build_room(),
        ):
            self._pages.addWidget(page)

    def _build_home(self) -> QWidget:
        """Page 0: 'Create room' and 'Join Meeting' buttons."""
        page = QWidget()
        layout = QVBoxLayout(page)
        create_btn = QPushButton("Create room")
        create_btn.clicked.connect(lambda: self._pages.setCurrentIndex(1))
        join_btn = QPushButton("Join Meeting")
        join_btn.clicked.connect(lambda: self._pages.setCurrentIndex(2))
        layout.addStretch()
        layout.addWidget(create_btn, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addWidget(join_btn, alignment=Qt.AlignmentFlag.AlignCenter)
        layout.addStretch()
        return page

    def _build_create_form(self) -> QWidget:
        """Page 1: UC1 room creation form."""
        page = QWidget()
        layout = QFormLayout(page)
        self._title = QLineEdit()
        self._name = QLineEdit()
        self._error = QLabel()
        self._error.setWordWrap(True)
        self._error.setStyleSheet("color: #c0392b;")
        self._create = QPushButton("Create")
        self._create.clicked.connect(self._on_create)
        self._cancel = QPushButton("Cancel")
        self._cancel.clicked.connect(self._on_create_cancel)
        layout.addRow("Room title", self._title)
        layout.addRow("Your name", self._name)
        for widget in (self._error, self._create, self._cancel):
            layout.addRow(widget)
        return page

    def _build_join_form(self) -> QWidget:
        """Page 2: UC2 join room form (Room ID, display name, Join, Cancel)."""
        page = QWidget()
        layout = QFormLayout(page)
        self._join_room_id = QLineEdit()
        self._join_name = QLineEdit()
        self._join_error = QLabel()
        self._join_error.setWordWrap(True)
        self._join_error.setStyleSheet("color: #c0392b;")
        self._join_btn = QPushButton("Join")
        self._join_btn.clicked.connect(self._on_join)
        self._join_cancel = QPushButton("Cancel")
        self._join_cancel.clicked.connect(self._on_join_cancel)  # A1
        layout.addRow("Room ID", self._join_room_id)
        layout.addRow("Your name", self._join_name)
        for widget in (self._join_error, self._join_btn, self._join_cancel):
            layout.addRow(widget)
        return page

    def _build_room(self) -> QWidget:
        """Page 3: title, Room ID, media status, screen view, members, buttons."""
        page = QWidget()
        layout = QVBoxLayout(page)
        self._room_title = QLabel()
        self._room_title.setTextFormat(Qt.TextFormat.PlainText)
        self._room_id = QLineEdit()
        self._room_id.setReadOnly(True)
        self._media_status = QLabel("Camera: Off | Microphone: Off")
        self._screen_status = QLabel()
        self._screen_status.setTextFormat(Qt.TextFormat.PlainText)
        self._screen_status.hide()
        self._screen_view = _ScreenDisplay()
        self._screen_view.hide()
        self._members = QListWidget()
        self._share_btn = QPushButton("Share Screen")
        self._share_btn.clicked.connect(self._on_share_clicked)
        self._leave_btn = QPushButton("Leave Meeting")
        self._leave_btn.clicked.connect(self._on_leave_clicked)
        for widget in (
            self._room_title,
            QLabel("Room ID"),
            self._room_id,
            self._media_status,
            self._screen_status,
            self._screen_view,
            self._members,
            self._share_btn,
            self._leave_btn,
        ):
            layout.addWidget(widget)
        layout.setStretchFactor(self._screen_view, 1)
        return page

    @asyncSlot()
    async def _on_create(self) -> None:
        """Handle UC1 'Create' button."""
        self._error.clear()
        self._set_create_form_enabled(False)
        try:
            room = await self._controller.create_room(
                self._title.text(),
                self._name.text(),
                self._show_members,
                self._show_peer_states,
            )
        except ValueError as error:
            self._error.setText(str(error))
        except SignalingError:
            self._error.setText(
                "Could not create the room. Check your connection and try again.")
        else:
            self._enter_room(room.title, room.room_id,
                             [self._controller.local_member], [])
        finally:
            self._set_create_form_enabled(True)

    @asyncSlot()
    async def _on_join(self) -> None:
        """Run UC2 when the user presses 'Join' (steps 3-11).

        @asyncSlot lets Qt call this coroutine from a button click. While it
        waits for the network, the window keeps responding.

        Each exception below matches one exception flow of the specification.
        """
        self._join_error.clear()
        self._set_join_form_enabled(False)
        try:
            room, states = await self._controller.join_room(
                self._join_room_id.text(),
                self._join_name.text(),
                self._show_members,
                self._show_peer_states,
            )
        except ValueError as error:
            # E1: invalid input; stay on step 2.
            self._join_error.setText(str(error))
        except RoomNotFoundError:
            # E2: room not found; stay on step 2.
            self._join_error.setText("Room not found")
        except RoomFullError:
            # E3: room full; stay on step 2.
            self._join_error.setText("Room is full")
        except AllConnectionsFailedError as error:
            # E5: all peer connections failed; end use case and go home.
            self._show_error("Connection failed", str(error))
            self._on_join_cancel()
        except SignalingError:
            # E4: signaling server unreachable; end use case and go home.
            self._show_error(
                "Connection error",
                "Could not reach the signaling server. Please try again later.",
            )
            self._on_join_cancel()
        except asyncio.CancelledError:
            pass  # the window was closed while joining; nothing to show
        else:
            # Step 11: show the room, its members and each connection.
            self._enter_room(
                room.title, room.room_id, self._controller.members, states)
        finally:
            self._set_join_form_enabled(True)

    def _on_leave_clicked(self) -> None:
        """Ask for confirmation (UC3 steps 1-2).

        open() returns at once, so the meeting continues behind the question.
        """
        box = QMessageBox(
            QMessageBox.Icon.Question, "Leave Meeting",
            "Do you want to leave this meeting?",
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            self)
        box.setDefaultButton(QMessageBox.StandardButton.No)
        box.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        box.finished.connect(self._on_leave_answered)
        self._leave_dialog = box
        box.open()

    def _on_leave_answered(self, answer: int) -> None:
        """Read the leave dialog reply immediately before Qt deletes it.

        @asyncSlot only schedules a coroutine for a later event-loop turn, so
        clearing self._leave_dialog synchronously prevents _on_removed() from
        calling reject() on a WA_DeleteOnClose dialog Qt has already deleted.

        Args:
            answer: The button that closed the question.
        """
        self._leave_dialog = None
        if answer != QMessageBox.StandardButton.Yes:
            return
        self._close_monitor_dialog()
        self._spawn_ui_task(self._leave_meeting())

    async def _leave_meeting(self) -> None:
        """Leave after 'Yes' (UC3 steps 3-11)."""
        self._leave_btn.setEnabled(False)
        self._leave_btn.setText("Leaving...")
        server_updated = await self._controller.leave_room()
        self._go_home()
        if not server_updated:
            # E1: the user has left, but Firebase may still list them.
            self._show_error(
                "Connection error",
                "You have left the meeting, but the signaling server could "
                "not be reached. Your name may still appear in the room.")

    def _on_removed(self) -> None:
        """Go home after the other participants removed us from the room."""
        if self._leave_dialog:
            self._leave_dialog.reject()  # the question is no longer relevant
        self._close_monitor_dialog()
        self._go_home()
        self._show_error(
            "Disconnected",
            "You lost the connection to the meeting. You can join it again.")

    @asyncSlot()
    async def _on_share_clicked(self) -> None:
        """Handle 'Share Screen' / 'Stop Sharing' (UC7 steps 1-2, 11)."""
        if self._controller.screen.is_sharing:
            self._share_btn.setEnabled(False)
            try:
                await self._controller.screen.stop()
            finally:
                self._share_btn.setEnabled(True)
            return

        sharer_id = self._controller.screen.current_sharer
        if sharer_id is not None:
            self._show_error(
                "Screen sharing",
                f"{self._member_name(sharer_id)} is already sharing their screen.")
            return

        self._share_btn.setEnabled(False)
        try:
            monitors = await self._controller.screen.list_monitors()
        except ScreenCaptureError as error:
            self._show_error("Screen sharing", str(error))
            return
        finally:
            self._share_btn.setEnabled(True)

        if self._controller.room is None:
            return
        sharer_id = self._controller.screen.current_sharer
        if sharer_id is not None:
            self._show_error(
                "Screen sharing",
                f"{self._member_name(sharer_id)} is already sharing their screen.")
            return
        if not monitors:
            self._show_error(
                "Screen sharing", "No monitor is available to share.")
            return
        self._open_monitor_dialog(monitors)

    def _open_monitor_dialog(self, monitors: list[MonitorInfo]) -> None:
        """Ask which whole monitor to share without blocking the event loop.

        open() is used instead of exec() so qasync keeps processing PING/PONG
        and incoming packets while the dialog is open.

        Args:
            monitors: Individual monitors returned by list_monitors().
        """
        self._close_monitor_dialog()
        dialog = QDialog(self)
        dialog.setWindowTitle("Choose Monitor to Share")
        dialog.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        layout = QVBoxLayout(dialog)
        layout.addWidget(QLabel("Select a monitor to share:"))
        picker = QListWidget()
        for monitor in monitors:
            picker.addItem(monitor.label)
        picker.setCurrentRow(0)
        layout.addWidget(picker)
        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(dialog.accept)
        buttons.rejected.connect(dialog.reject)
        layout.addWidget(buttons)

        dialog.finished.connect(
            lambda result: self._on_monitor_dialog_finished(
                result, picker, monitors))
        self._monitor_dialog = dialog
        dialog.open()

    def _on_monitor_dialog_finished(
        self,
        result: int,
        picker: QListWidget,
        monitors: list[MonitorInfo],
    ) -> None:
        """Read the selected monitor synchronously, then start sharing async.

        @asyncSlot only schedules a coroutine to run on a later loop turn,
        after WA_DeleteOnClose has already deleted the dialog and its
        QListWidget. Reading `picker.currentRow()` here captures plain
        MonitorInfo data while the widgets still exist.

        Args:
            result: QDialog.DialogCode value returned by the dialog.
            picker: List widget displaying the monitor choices.
            monitors: Monitors matching the rows in `picker`.
        """
        self._monitor_dialog = None
        if result != QDialog.DialogCode.Accepted:
            return
        if self._controller.room is None:
            return
        row = picker.currentRow()
        if not 0 <= row < len(monitors):
            return
        self._spawn_ui_task(self._start_screen_share(monitors[row]))

    async def _start_screen_share(self, monitor: MonitorInfo) -> None:
        """Start sharing `monitor` without referencing any dialog widgets.

        Args:
            monitor: Plain MonitorInfo chosen by the user.
        """
        if self._controller.room is None:
            return
        self._share_btn.setEnabled(False)
        try:
            await self._controller.screen.start(monitor.index)
        except AlreadySharingError as error:
            self._show_error(
                "Screen sharing",
                f"{self._member_name(error.sharer_id)} is already sharing "
                "their screen.")
        except ScreenCaptureError as error:
            self._show_error("Screen sharing", str(error))
        except Exception as error:
            self._show_error(
                "Screen sharing",
                f"Could not start screen sharing: {error}")
        finally:
            self._share_btn.setEnabled(True)

    def _spawn_ui_task(self, coro) -> None:
        """Run an async UI action in the background and keep a reference to it."""
        task = asyncio.create_task(coro)
        self._ui_tasks.add(task)
        task.add_done_callback(self._ui_tasks.discard)

    def _close_monitor_dialog(self) -> None:
        """Close the monitor selection dialog if it is currently open."""
        if self._monitor_dialog is not None:
            dialog = self._monitor_dialog
            self._monitor_dialog = None
            dialog.reject()

    def _on_sharer_change(self, sharer_id: int | None) -> None:
        """Update status text, button label, and shared-screen viewing area.

        Args:
            sharer_id: Active sharer's sender_id, or None if nobody shares.
        """
        self._active_sharer_id = sharer_id
        local_id = (
            self._controller.local_member.sender_id
            if self._controller.local_member
            else None
        )
        if sharer_id is None:
            self._screen_status.clear()
            self._screen_status.hide()
            self._screen_view.clear_frame()
            self._screen_view.hide()
            self._members.setMaximumHeight(QWIDGETSIZE_MAX)
            self._share_btn.setText("Share Screen")
        elif sharer_id == local_id:
            self._screen_status.setText("You are sharing your screen")
            self._screen_status.show()
            self._screen_view.clear_frame()
            self._screen_view.hide()
            self._members.setMaximumHeight(QWIDGETSIZE_MAX)
            self._share_btn.setText("Stop Sharing")
        else:
            self._screen_status.setText(
                f"{self._member_name(sharer_id)} is sharing their screen")
            self._screen_status.show()
            self._screen_view.show()
            self._members.setMaximumHeight(110)
            self._share_btn.setText("Share Screen")

    def _on_screen_frame(self, sender_id: int, frame: ScreenFrame) -> None:
        """Display one decoded remote screen frame while keeping aspect ratio.

        Args:
            sender_id: sender_id that produced the frame.
            frame: Validated packed RGB image data.
        """
        if sender_id != self._active_sharer_id:
            return
        local_id = (
            self._controller.local_member.sender_id
            if self._controller.local_member
            else None
        )
        if sender_id == local_id:
            return
        bytes_per_line = frame.width * 3
        image = QImage(
            frame.rgb_bytes,
            frame.width,
            frame.height,
            bytes_per_line,
            QImage.Format.Format_RGB888,
        ).copy()
        self._screen_view.set_frame(QPixmap.fromImage(image))

    def _on_screen_error(self, message: str) -> None:
        """Show a non-blocking warning when capture stops unexpectedly (E2)."""
        self._show_error("Screen sharing", message)

    def _on_screen_conflict(self, winner_id: int) -> None:
        """Explain why local sharing stopped after a simultaneous start (E5)."""
        self._show_error(
            "Screen sharing",
            f"{self._member_name(winner_id)} started sharing at the same "
            "time, so your sharing was stopped.")

    def _member_name(self, sender_id: int) -> str:
        """Return the display name for `sender_id`, or a fallback label."""
        for member in self._members_cache:
            if member.sender_id == sender_id:
                return member.name
        return f"Peer {sender_id}"

    def _go_home(self) -> None:
        """Reset the room page and both forms, then show the home page."""
        self._close_monitor_dialog()
        self._leave_btn.setEnabled(True)
        self._leave_btn.setText("Leave Meeting")
        self._share_btn.setEnabled(True)
        self._share_btn.setText("Share Screen")
        self._active_sharer_id = None
        self._screen_status.clear()
        self._screen_status.hide()
        self._screen_view.clear_frame()
        self._screen_view.hide()
        self._members.setMaximumHeight(QWIDGETSIZE_MAX)
        self._members_cache = []
        self._peer_states = {}
        self._members.clear()
        self._on_create_cancel()
        self._on_join_cancel()

    def _enter_room(
        self,
        title: str,
        room_id: str,
        members: list[Member],
        states: list[PeerState],
    ) -> None:
        """Fill in and show the meeting room page.

        Args:
            title: Room title.
            room_id: Room ID, shown so that the user can share it.
            members: Everyone in the room, including the user.
            states: Connection state of each remote peer.
        """
        self._room_title.setText(title)
        self._room_id.setText(room_id)
        self._media_status.setText("Camera: Off | Microphone: Off")
        self._members_cache = list(members)
        self._peer_states = {s.member.sender_id: s for s in states}
        self._render_members()
        self._pages.setCurrentIndex(3)

    def _on_create_cancel(self) -> None:
        """Clear the create form and return home."""
        self._title.clear()
        self._name.clear()
        self._error.clear()
        self._pages.setCurrentIndex(0)

    def _on_join_cancel(self) -> None:
        """Clear the join form and return to the home page (A1)."""
        self._join_room_id.clear()
        self._join_name.clear()
        self._join_error.clear()
        self._pages.setCurrentIndex(0)

    def _set_create_form_enabled(self, enabled: bool) -> None:
        """Enable or disable the create form controls."""
        for widget in (self._title, self._name, self._create, self._cancel):
            widget.setEnabled(enabled)

    def _set_join_form_enabled(self, enabled: bool) -> None:
        """Enable the join form, or disable it while joining.

        Args:
            enabled: False prevents a second click during the attempt.
        """
        self._join_btn.setText("Join" if enabled else "Joining...")
        for widget in (
            self._join_room_id, self._join_name,
            self._join_btn, self._join_cancel,
        ):
            widget.setEnabled(enabled)

    def _show_error(self, title: str, text: str) -> None:
        """Show an error dialog without blocking the event loop.

        open() returns immediately. exec() or QMessageBox.warning() would
        start a second Qt event loop inside our coroutine, which can break
        other asyncio tasks.

        Args:
            title: Title of the dialog.
            text: Message for the user.
        """
        box = QMessageBox(
            QMessageBox.Icon.Warning, title, text,
            QMessageBox.StandardButton.Ok, self)
        box.setTextFormat(Qt.TextFormat.PlainText)
        box.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        box.open()

    def _show_members(self, members: list[Member]) -> None:
        """Update cached members and redraw the participant list."""
        self._members_cache = list(members)
        self._render_members()
        local_id = (
            self._controller.local_member.sender_id
            if self._controller.local_member
            else None
        )
        if (self._active_sharer_id is not None
                and self._active_sharer_id != local_id):
            self._screen_status.setText(
                f"{self._member_name(self._active_sharer_id)} is sharing "
                "their screen")

    def _show_peer_states(self, states: list[PeerState]) -> None:
        """Replace all peer connection statuses and redraw the list."""
        self._peer_states = {s.member.sender_id: s for s in states}
        self._render_members()

    def _render_members(self) -> None:
        """Display each member along with their ICE connection status."""
        self._members.clear()
        local_id = (
            self._controller.local_member.sender_id
            if self._controller.local_member
            else None
        )
        for m in self._members_cache:
            if m.sender_id == local_id:
                label = f"{m.sender_id}. {m.name} (You)"
            else:
                state = self._peer_states.get(m.sender_id)
                if state is None:
                    label = f"{m.sender_id}. {m.name} — connecting"
                elif state.status == PeerStatus.CONNECTED:
                    cand = f" ({state.candidate_type})" if state.candidate_type else ""
                    label = f"{m.sender_id}. {m.name} — connected{cand}"
                elif state.status == PeerStatus.FAILED:
                    label = f"{m.sender_id}. {m.name} — failed ({state.reason})"
                else:
                    label = f"{m.sender_id}. {m.name} — {state.status.value}"
            self._members.addItem(label)

    def closeEvent(self, event) -> None:
        """Tell main.py that the user closed the window."""
        self.closed.set()
        super().closeEvent(event)
