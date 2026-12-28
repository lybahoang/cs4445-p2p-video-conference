"""The window: shows pages and forwards clicks. It never touches the network."""
import asyncio

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (QFormLayout, QLabel, QLineEdit, QListWidget,
                             QMainWindow, QPushButton, QStackedWidget,
                             QVBoxLayout, QWidget)
from qasync import asyncSlot

from app.models import Member
from app.room.room_controller import RoomController
from app.signaling.signaling_client import SignalingError


class MainWindow(QMainWindow):
    """Three pages: home, creation form and meeting room."""

    def __init__(self, controller: RoomController) -> None:
        """Build the pages and show the home page."""
        super().__init__()
        self._controller = controller
        self.closed = asyncio.Event()  # main.py waits for this
        self.setWindowTitle("P2P Video Conference")
        self.resize(480, 320)
        self._pages = QStackedWidget()
        self.setCentralWidget(self._pages)
        for page in (self._build_home(), self._build_form(),
                     self._build_room()):
            self._pages.addWidget(page)

    def _build_home(self) -> QWidget:
        """Page 0: the "Create room" button."""
        page = QWidget()
        button = QPushButton("Create room")
        button.clicked.connect(lambda: self._pages.setCurrentIndex(1))
        QVBoxLayout(page).addWidget(button, alignment=Qt.AlignmentFlag.AlignCenter)
        return page

    def _build_form(self) -> QWidget:
        """Page 1: inputs, error message, create and cancel buttons."""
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
        self._cancel.clicked.connect(self._on_cancel)  # alternative flow A2
        layout.addRow("Room title", self._title)
        layout.addRow("Your name", self._name)
        for widget in (self._error, self._create, self._cancel):
            layout.addRow(widget)
        return page

    def _build_room(self) -> QWidget:
        """Page 2: title, room ID (selectable, to share) and member list."""
        page = QWidget()
        layout = QVBoxLayout(page)
        self._room_title = QLabel()
        self._room_title.setTextFormat(Qt.TextFormat.PlainText)
        self._room_id = QLineEdit()
        self._room_id.setReadOnly(True)
        self._members = QListWidget()
        for widget in (self._room_title, QLabel("Room ID"), self._room_id,
                       self._members):
            layout.addWidget(widget)
        return page

    @asyncSlot()
    async def _on_create(self) -> None:
        """Handle "Create". asyncSlot keeps the window responsive meanwhile."""
        self._error.clear()
        self._set_form_enabled(False)  # prevents double clicks
        try:
            room = await self._controller.create_room(
                self._title.text(), self._name.text(), self._show_members)
        except ValueError as error:
            self._error.setText(str(error))
        except SignalingError:
            self._error.setText("Could not create the room. Check your "
                                "connection and try again.")
        else:
            self._room_title.setText(room.title)
            self._room_id.setText(room.room_id)
            self._show_members([self._controller.local_member])
            self._pages.setCurrentIndex(2)
        finally:
            self._set_form_enabled(True)

    def _on_cancel(self) -> None:
        """Clear the form and go home; nothing is sent to Firebase."""
        self._title.clear()
        self._name.clear()
        self._error.clear()
        self._pages.setCurrentIndex(0)

    def _set_form_enabled(self, enabled: bool) -> None:
        """Enable or disable the form controls."""
        for widget in (self._title, self._name, self._create, self._cancel):
            widget.setEnabled(enabled)

    def _show_members(self, members: list[Member]) -> None:
        """Redraw the member list."""
        self._members.clear()
        self._members.addItems(f"{m.sender_id}. {m.name}" for m in members)

    def closeEvent(self, event) -> None:
        """Tell main.py that the user closed the window."""
        self.closed.set()
        super().closeEvent(event)
