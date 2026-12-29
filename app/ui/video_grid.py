"""Shows one video tile for every participant."""
from PyQt6.QtCore import Qt
from PyQt6.QtGui import QImage, QPainter, QPixmap
from PyQt6.QtWidgets import QGridLayout, QWidget

from app.models import Member
from app.services.camera_service import VideoFrame


class VideoTile(QWidget):
    """The camera picture of one participant, or a name if it is off."""

    def __init__(self) -> None:
        """Start with the camera off."""
        super().__init__()
        self._name = ""
        self._picture: QPixmap | None = None
        self.setMinimumSize(200, 150)

    @property
    def has_picture(self) -> bool:
        """True while a camera picture is shown."""
        return self._picture is not None

    def set_name(self, name: str) -> None:
        """Change the name shown on the tile.

        Args:
            name: Display name of the participant.
        """
        self._name = name
        self.update()  # asks Qt to call paintEvent() soon

    def set_frame(self, frame: VideoFrame | None) -> None:
        """Show a new picture.

        Args:
            frame: The picture, or None if the camera is off.
        """
        if frame is None:
            self._picture = None
        else:
            image = QImage(frame.data, frame.width, frame.height,
                           3 * frame.width, QImage.Format.Format_BGR888)
            self._picture = QPixmap.fromImage(image)  # copies the data
        self.update()

    def paintEvent(self, event) -> None:
        """Draw the picture as large as possible without distorting it."""
        painter = QPainter(self)
        painter.fillRect(self.rect(), Qt.GlobalColor.black)
        painter.setPen(Qt.GlobalColor.white)
        if self._picture is None:
            painter.drawText(self.rect(), Qt.AlignmentFlag.AlignCenter,
                             f"{self._name}\nCamera off")
            return
        size = self._picture.size().scaled(
            self.size(), Qt.AspectRatioMode.KeepAspectRatio)
        target = self.rect()
        target.setSize(size)
        target.moveCenter(self.rect().center())
        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)
        painter.drawPixmap(target, self._picture)
        label = painter.fontMetrics().boundingRect(self._name)
        label.adjust(-6, -3, 6, 3)
        label.moveBottomLeft(self.rect().bottomLeft())
        painter.fillRect(label, Qt.GlobalColor.black)
        painter.drawText(label, Qt.AlignmentFlag.AlignCenter, self._name)


class VideoGrid(QWidget):
    """Arranges the tiles: up to 2 per row for 1-4 people, 3 for 5 people."""

    def __init__(self) -> None:
        """Start without tiles."""
        super().__init__()
        self._layout = QGridLayout(self)
        self._layout.setContentsMargins(0, 0, 0, 0)
        self.tiles: dict[int, VideoTile] = {}  # by sender_id

    def set_members(self, members: list[Member], local_id: int | None) -> None:
        """Add, rename and remove tiles to match the participant list.

        Args:
            members: Everyone in the room.
            local_id: Our own sender_id.
        """
        current = {m.sender_id for m in members}
        for sender_id in self.tiles.keys() - current:
            tile = self.tiles.pop(sender_id)
            self._layout.removeWidget(tile)
            tile.hide()
            tile.deleteLater()
        columns = 3 if len(members) > 4 else 2
        for position, member in enumerate(members):
            tile = self.tiles.setdefault(member.sender_id, VideoTile())
            you = " (You)" if member.sender_id == local_id else ""
            tile.set_name(member.name + you)
            # Adding a widget again only moves it to its new cell.
            self._layout.addWidget(tile, *divmod(position, columns))

    def show_frame(self, sender_id: int, frame: VideoFrame | None) -> None:
        """Show a picture on the tile of one participant.

        Args:
            sender_id: The participant; ignored if they are not in the room.
            frame: The picture, or None if the camera is off.
        """
        tile = self.tiles.get(sender_id)
        if tile:
            tile.set_frame(frame)
