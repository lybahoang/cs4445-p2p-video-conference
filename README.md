# P2P Video Conference (UC-01: Create Meeting Room)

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
    app/models.py   shared data objects
    tests/          unit tests
Add later: app/network (PeerManager), app/protocol (packet, PacketRouter),
app/services (chat, audio, camera, screen).

## Not done yet
Leaving a room (the room stays on Firebase after you close the app),
reconnecting the member listener, joining, and ICE.
