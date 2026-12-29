"""Entry point: create the objects, connect them and start the event loop."""
import asyncio
import sys

import qasync
from PyQt6.QtWidgets import QApplication

from app.config import load_database_url
from app.network.peer_manager import PeerManager
from app.room.room_controller import RoomController
from app.signaling.signaling_client import SignalingClient
from app.ui.main_window import MainWindow


async def run() -> None:
    """Show the window, wait until it is closed, then release resources."""
    signaling = SignalingClient(load_database_url())
    peer_manager = PeerManager()
    peer_manager.start_nat_detection()
    controller = RoomController(signaling, peer_manager)
    window = MainWindow(controller)
    window.show()
    await window.closed.wait()
    try:
        await controller.leave_room()  # UC3 A2; also stops a join
        await signaling.close()
    finally:
        await controller.close()
        controller.audio.export_metrics()  # UC5
        # Last, so that attempts stopped by leave_room() are included.
        peer_manager.export_metrics()
        controller.camera.export_metrics()


if __name__ == "__main__":
    app = QApplication(sys.argv)
    app.setQuitOnLastWindowClosed(False)  # let run() finish its cleanup first
    loop = qasync.QEventLoop(app)         # one loop for both Qt and asyncio
    asyncio.set_event_loop(loop)
    with loop:
        loop.run_until_complete(run())
