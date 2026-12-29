# P2P Video Conference (UC1: Create, UC2: Join, UC3: Leave, UC4: Chat, UC5: Microphone, UC6: Camera, UC7: Screen Sharing)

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
    app/ui          widgets only (including monitor picker and screen viewer)
    app/room        RoomController: use case logic
    app/signaling   SignalingClient: Firebase only
    app/network     PeerManager: ICE connections (UDP) to other peers
    app/protocol    packet format, fragment splitting/reassembly, PacketRouter
    app/services    PresenceService (UC3), MediaStateService, ScreenService (UC7)
    app/models.py   shared data objects
    tests/          unit tests
Add later: app/services (chat, audio, camera). Each service registers its
packet types with PacketRouter.

## UC7 Screen Sharing
- Whole-monitor sharing only (`mss` skips `monitors[0]`, the combined desktop).
- One sharer at a time: if two start together, the lower `sender_id` continues.
- `MEDIA_STATE` (type 9) is owned solely by `MediaStateService` (bit 0 mic,
  bit 1 camera, bit 2 screen), sent on change, to newly connected peers, and
  every 2 seconds.
- `SCREEN` (type 8) JPEGs are fragmented into <=1190-byte payloads (max 255
  fragments), paced across the frame interval, scaled down to at most 1280 px
  wide (never enlarged), and processed in dedicated worker threads so PING/PONG
  and the UI stay responsive.

## Screen sharing by operating system
- Windows: no screen permission needed; allow Python in the firewall if asked.
- macOS: allow Screen Recording for the app that runs Python (Terminal or VS Code), then quit and reopen it. Without this, viewers may see only the wallpaper.
- Linux: works on X11. Sharing is not supported on Wayland, but viewing works.
    app/protocol    packet format and PacketRouter
    app/services    PresenceService: LEAVE, PING/PONG, 6-second timeout
                    ChatService: CHAT, ACK, resending lost messages
                    CameraService: capture, JPEG, send, receive
                    MediaStateService: tells peers which media are on
                    AudioService: microphone, mixing, speaker
                    AudioQueue: puts one person's sound in the right order
    app/models.py   shared data objects
    tests/          unit tests
Add later: app/services (chat, screen). Each service registers
its packet types with PacketRouter.

## Microphone (UC5)
Use headphones. There is no echo cancellation, so with open speakers the
others hear themselves. Plug the headphones in before you start the app. If
you plug in something later, restart the app.
macOS asks once whether the terminal may use the microphone. If you said no,
the others hear nothing. You can change it in System Settings > Privacy.
How well we heard each person is saved in audio_metrics.csv when the app closes.

## Not done yet
Reconnecting the Firebase listeners after a network failure. All participants
must run a version with UC3: older versions do not answer PING and are removed
from the room after 6 seconds. Chat needs UC4 on both sides: a version without
it does not send ACK, so its user is shown as "not delivered".
