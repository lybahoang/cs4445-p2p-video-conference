# P2P Video Conference (UC1: Create, UC2: Join, UC3: Leave, UC4: Chat, UC6: Camera)

## Setup (Python 3.11+)
    python -m venv .venv
    source .venv/bin/activate      # Windows: .venv\Scripts\activate
    pip install -r requirements.txt
    cp .env.example .env           # Windows: copy, then edit the URL

In the Firebase console, create a Realtime Database and set these rules
(for development only: anyone who knows a room ID can read and change it):

    {"rules": {"rooms": {"$roomId": {".read": true, ".write": true}}}}

## Run
    python main.py
    python -m pytest

## Layout
    app/ui          widgets only
    app/room        RoomController: use case logic
    app/signaling   SignalingClient: Firebase only
    app/network     PeerManager: ICE connections (UDP) to other peers
    app/protocol    packet format and PacketRouter
    app/services    PresenceService: LEAVE, PING/PONG, 6-second timeout
                    ChatService: CHAT, ACK, resending lost messages
                    CameraService: capture, JPEG, send, receive
                    MediaStateService: tells peers which media are on
    app/models.py   shared data objects
    tests/          unit tests
Add later: app/services (audio, screen). Each service registers
its packet types with PacketRouter.

## Camera (UC6)
The first time on macOS, allow the camera in System Settings > Privacy &
Security > Camera and try again. When the app closes, camera_metrics.csv gets
the shown and dropped images and the images per second for each video we saw.

## Not done yet
Reconnecting the Firebase listeners after a network failure. All participants
must run a version with UC3: older versions do not answer PING and are removed
from the room after 6 seconds. Chat needs UC4 on both sides: a version without
it does not send ACK, so its user is shown as "not delivered".
