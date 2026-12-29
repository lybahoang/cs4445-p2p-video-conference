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
from PyQt6.QtWidgets import (QFormLayout, QHBoxLayout, QLabel, QLineEdit,
                             QListWidget, QMainWindow, QMessageBox,
                             QPlainTextEdit, QPushButton, QStackedWidget,
                             QVBoxLayout, QWidget)
from qasync import asyncSlot

from app.models import ChatMessage, Member, PeerState, PeerStatus
from app.room.room_controller import AllConnectionsFailedError, RoomController
from app.services.audio_service import MicrophoneError
from app.services.camera_service import CameraError
from app.services.chat_service import NoRecipientError
from app.signaling.signaling_client import (RoomFullError, RoomNotFoundError,
                                            SignalingError)
from app.ui.video_grid import VideoGrid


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
        self._controller.camera.on_error = self._on_camera_error
        self._controller.audio.on_error = self._on_audio_error
        self._controller.audio.on_change = self._render_members
        self._controller.on_chat_message = self._add_chat_message
        self._controller.on_chat_update = self._on_chat_update
        self._chat_messages: list[ChatMessage] = []  # oldest first
        self._leave_dialog: QMessageBox | None = None
        self._monitor_dialog: QDialog | None = None
        self._ui_tasks: set[asyncio.Task] = set()
        self._active_sharer_id: int | None = None
        self._members_cache: list[Member] = []
        self._peer_states: dict[int, PeerState] = {}
        self.closed = asyncio.Event()  # main.py waits for this
        self.setWindowTitle("P2P Video Conference")
        self.resize(1100, 760)
        self.resize(760, 640)  # must fit on a small laptop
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
        """Page 3: title, Room ID, videos, participants and the buttons."""
        """Page 3: room details, videos, participants, chat and buttons."""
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
        self._videos = VideoGrid()
        self._controller.camera.on_frame = self._videos.show_frame
        self._members = QListWidget()
        self._camera_btn = QPushButton("Turn camera on")
        self._camera_btn.clicked.connect(self._on_camera_clicked)
        self._mic_btn = QPushButton("Turn microphone on")
        self._mic_btn.clicked.connect(self._on_mic_clicked)
        self._leave_btn = QPushButton("Leave Meeting")
        self._leave_btn.clicked.connect(self._on_leave_clicked)
        middle = QWidget()  # participants on the left, chat on the right
        columns = QHBoxLayout(middle)
        columns.setContentsMargins(0, 0, 0, 0)
        columns.addWidget(self._members, stretch=2)
        columns.addWidget(self._build_chat(), stretch=3)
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
        ):
            layout.addWidget(widget)
        layout.addWidget(self._videos, stretch=3)
        layout.addWidget(middle, stretch=1)
        buttons = QHBoxLayout()
        buttons.addWidget(self._camera_btn)
        buttons.addWidget(self._mic_btn)
        buttons.addWidget(self._leave_btn)
        layout.addLayout(buttons)
        return page

    def _build_chat(self) -> QWidget:
        """Build the chat panel of page 3: messages, input and Send (UC4)."""
        panel = QWidget()
        layout = QVBoxLayout(panel)
        layout.setContentsMargins(0, 0, 0, 0)
        # Messages come from other people. A plain text widget shows HTML tags
        # as normal characters instead of interpreting them.
        self._chat_view = QPlainTextEdit()
        self._chat_view.setReadOnly(True)
        self._chat_view.setPlaceholderText("No messages yet")
        self._chat_error = QLabel()
        self._chat_error.setWordWrap(True)
        self._chat_error.setStyleSheet("color: #c0392b;")
        self._chat_input = QLineEdit()
        self._chat_input.setPlaceholderText("Type a message")
        self._chat_input.returnPressed.connect(self._on_send_chat)
        self._chat_send = QPushButton("Send")
        self._chat_send.clicked.connect(self._on_send_chat)
        row = QHBoxLayout()
        row.addWidget(self._chat_input)
        row.addWidget(self._chat_send)
        layout.addWidget(self._chat_view)
        layout.addWidget(self._chat_error)
        layout.addLayout(row)
        return panel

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

    @asyncSlot()
    async def _on_camera_clicked(self) -> None:
        """Switch our camera on or off."""
        camera = self._controller.camera
        self._camera_btn.setEnabled(False)  # opening may take a few seconds
        try:
            if camera.is_on:
                await camera.stop()
            else:
                self._camera_btn.setText("Starting camera...")
                await camera.start()
        except CameraError as error:
            self._show_error("Camera error", str(error))
        finally:
            # Stay disabled if the user is leaving in the meantime.
            self._camera_btn.setEnabled(self._leave_btn.isEnabled())
            self._show_camera_state()

    def _on_camera_error(self, message: str) -> None:
        """React to a camera that failed while it was on, e.g. unplugged.

        Args:
            message: Text for the user.
        """
        self._show_camera_state()
        self._show_error("Camera error", message)

    def _show_camera_state(self) -> None:
        """Update the status line and the button text."""
        is_on = self._controller.camera.is_on
        self._show_media_status()
        self._camera_btn.setText(f"Turn camera {'off' if is_on else 'on'}")

    def _show_mic_state(self) -> None:
        """Update the status line and the text of the microphone button."""
        is_on = self._controller.audio.is_on
        self._show_media_status()
        self._mic_btn.setText(f"Turn microphone {'off' if is_on else 'on'}")

    def _show_media_status(self) -> None:
        """Show in one line whether our camera and microphone are on."""
        camera = "On" if self._controller.camera.is_on else "Off"
        microphone = "On" if self._controller.audio.is_on else "Off"
        self._media_status.setText(
            f"Camera: {camera} | Microphone: {microphone}")

    @asyncSlot()
    async def _on_mic_clicked(self) -> None:
        """Turn our microphone on or off (UC5)."""
        audio = self._controller.audio
        self._mic_btn.setEnabled(False)  # no second click while it opens
        try:
            if audio.is_on:
                await audio.stop()
            else:
                await audio.start()
        except MicrophoneError as error:
            self._show_error("Microphone error", str(error))  # E1
        finally:
            # same as the camera button: stay disabled if we are leaving
            self._mic_btn.setEnabled(self._leave_btn.isEnabled())
            self._show_mic_state()

    def _on_audio_error(self, message: str) -> None:
        """React to a microphone or speaker that doesn't work.

        Args:
            message: Text for the user.
        """
        self._show_mic_state()
        self._show_error("Sound error", message)
    def _on_send_chat(self) -> None:
        """Run UC4 when the user presses 'Send' or Enter.

        send_chat() does not wait for the network, so this can be a normal
        function instead of a coroutine.
        """
        self._chat_error.clear()
        try:
            message = self._controller.send_chat(self._chat_input.text())
        except (ValueError, NoRecipientError) as error:
            # E1, E2: keep the text so that the user can correct or resend it.
            self._chat_error.setText(str(error))
            return
        self._chat_input.clear()
        self._add_chat_message(message)

    def _add_chat_message(self, message: ChatMessage) -> None:
        """Add a message at the end of the chat (UC4 steps 3 and 6).

        Args:
            message: Our own message, or one from another participant.
        """
        self._chat_messages.append(message)
        self._render_chat()

    def _on_chat_update(self, _message: ChatMessage) -> None:
        """Redraw the chat after a delivery status has changed (step 7)."""
        self._render_chat()

    def _render_chat(self) -> None:
        """Show all messages, one line each.

        The view follows new messages only if the user is already at the end.
        Otherwise they are reading older messages, so it must not move.
        """
        bar = self._chat_view.verticalScrollBar()
        position, at_end = bar.value(), bar.value() == bar.maximum()
        self._chat_view.setPlainText(
            "\n".join(self._chat_line(m) for m in self._chat_messages))
        bar.setValue(bar.maximum() if at_end else position)

    def _chat_line(self, message: ChatMessage) -> str:
        """Describe one message, and its delivery if it is our own.

        Args:
            message: The message.

        Returns:
            For example "14:05 An (You): Hello [delivered]".
        """
        # Without line breaks, nobody can fake a line from somebody else.
        text = " ".join(message.text.splitlines())
        start = f"{message.time:%H:%M} {message.sender.name}"
        if message.sender != self._controller.local_member:
            return f"{start}: {text}"
        if message.not_delivered_to:
            names = ", ".join(m.name for m in message.not_delivered_to)
            status = f"not delivered to {names}"
        elif message.waiting_for:
            status = "sending..."
        else:
            status = "delivered"
        return f"{start} (You): {text} [{status}]"

    def _reset_chat(self) -> None:
        """Forget all messages; they exist only while we are in the room."""
        self._chat_messages = []
        self._chat_view.clear()
        self._chat_error.clear()
        self._chat_input.clear()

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
        self._camera_btn.setEnabled(False)
        self._mic_btn.setEnabled(False)
        self._leave_btn.setText("Leaving...")
        self._chat_input.setEnabled(False)
        self._chat_send.setEnabled(False)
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
        self._camera_btn.setEnabled(True)
        self._mic_btn.setEnabled(True)
        self._leave_btn.setText("Leave Meeting")
        self._share_btn.setEnabled(True)
        self._share_btn.setText("Share Screen")
        self._active_sharer_id = None
        self._screen_status.clear()
        self._screen_status.hide()
        self._screen_view.clear_frame()
        self._screen_view.hide()
        self._members.setMaximumHeight(QWIDGETSIZE_MAX)
        self._chat_input.setEnabled(True)
        self._chat_send.setEnabled(True)
        self._members_cache = []
        self._peer_states = {}
        self._members.clear()
        self._videos.set_members([], None)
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
        self._show_camera_state()
        self._show_mic_state()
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
        # A peer that was already connected may have written to us while we
        # were still joining, so a failed join must clear the chat as well.
        self._reset_chat()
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
        self._videos.set_members(self._members_cache, local_id)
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
            if m.sender_id in self._controller.audio.mic_on_ids:
                label += ", mic on"
            self._members.addItem(label)

    def closeEvent(self, event) -> None:
        """Tell main.py that the user closed the window."""
        self.closed.set()
        super().closeEvent(event)
