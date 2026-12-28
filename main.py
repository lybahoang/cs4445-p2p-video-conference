"""Entry point: create the objects, connect them and start the event loop."""
import asyncio
import sys

import qasync
from PyQt6.QtWidgets import QApplication

from app.config import load_database_url
from app.room.room_controller import RoomController
from app.signaling.signaling_client import SignalingClient
from app.ui.main_window import MainWindow


async def run() -> None:
    """Show the window, wait until it is closed, then release the network."""
    signaling = SignalingClient(load_database_url())
    window = MainWindow(RoomController(signaling))
    window.show()
    await window.closed.wait()
    await signaling.close()


if __name__ == "__main__":
    app = QApplication(sys.argv)
    app.setQuitOnLastWindowClosed(False)  # let run() finish its cleanup first
    loop = qasync.QEventLoop(app)         # one loop for both Qt and asyncio
    asyncio.set_event_loop(loop)
    with loop:
        loop.run_until_complete(run())
