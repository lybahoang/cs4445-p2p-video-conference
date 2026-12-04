"""
FAKE backend, only for testing the UI before the real modules are ready.
It is NOT the real Meeting Manager / Signaling Client (those use Firebase).

- MockSignaling: stores rooms in a JSON file in the temp folder, so several windows
  (several `python ui.py --demo` processes on the same machine) share the same "server".
- MockNatTraversalManager: discoverPublic() / discoverPrivate() like in the Word doc.
  With --stun it uses query_stun() from nat_traversal.py, otherwise it returns a fake public address.
- MockMeetingManager: createMeeting(title, name) / joinMeeting(room_id, name), same interface the UI expects.
"""

import json
import os
import random
import socket
import string
import tempfile
import threading
import time

UDP_PORT = 8386          # agreed UDP port
MAX_PARTICIPANTS = 5
DB_FILE = os.path.join(tempfile.gettempdir(), "p2p_mock_signaling.json")


class MockSignaling:
    def _load(self):
        try:
            with open(DB_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            return {}

    def _save(self, db):
        tmp = DB_FILE + f".{os.getpid()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(db, f, indent=2)
        os.replace(tmp, DB_FILE)

    def create_room(self, title, peer):
        db = self._load()
        room_id = "".join(random.choices(string.digits, k=6))
        while room_id in db:
            room_id = "".join(random.choices(string.digits, k=6))
        db[room_id] = {"room_id": room_id, "title": title, "participants": [peer]}
        self._save(db)
        return db[room_id]

    def get_room(self, room_id):
        return self._load().get(room_id)

    def add_peer(self, room_id, peer):
        db = self._load()
        room = db.get(room_id)
        if room is None:
            return None, "ROOM_NOT_FOUND"
        if len(room["participants"]) >= MAX_PARTICIPANTS:
            return None, "ROOM_FULL"
        room["participants"].append(peer)
        self._save(db)
        return room, None


class MockNatTraversalManager:
    def __init__(self, use_stun=False):
        self.use_stun = use_stun

    def discoverPrivate(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))   # no packet is sent, just picks the outgoing interface
            return s.getsockname()[0]
        except OSError:
            return "127.0.0.1"
        finally:
            s.close()

    def discoverPublic(self):
        if not self.use_stun:
            time.sleep(0.5)  # pretend we are waiting for STUN
            return f"203.0.113.{random.randint(1, 254)}", random.randint(20000, 60000)
        from nat_traversal import query_stun
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(3.0)
        try:
            try:
                sock.bind(("0.0.0.0", UDP_PORT))
            except OSError:          # port already used by another demo window
                sock.bind(("0.0.0.0", 0))
            return query_stun(sock, "stun.l.google.com", 19302)
        finally:
            sock.close()


class MockMeetingManager:
    def __init__(self, use_stun=False):
        self.nat = MockNatTraversalManager(use_stun)
        self.signaling = MockSignaling()
        self._listener = None
        self._watch_stop = threading.Event()

    def set_participant_joined_listener(self, callback):
        self._listener = callback

    def _my_peer_info(self, name, is_host):
        pub_ip, pub_port = self.nat.discoverPublic()
        priv_ip = self.nat.discoverPrivate()
        return {"name": name, "public_addr": f"{pub_ip}:{pub_port}",
                "private_addr": f"{priv_ip}:{UDP_PORT}", "is_host": is_host}

    def createMeeting(self, title, name):
        try:
            peer = self._my_peer_info(name, True)
        except Exception as e:
            return {"ok": False, "error": f"NAT discovery failed: {e}", "room": None, "self_name": name}
        room = self.signaling.create_room(title, peer)
        self._watch(room["room_id"], len(room["participants"]))
        return {"ok": True, "error": None, "room": room, "self_name": name}

    def joinMeeting(self, room_id, name):
        if self.signaling.get_room(room_id) is None:
            return {"ok": False, "error": "ROOM_NOT_FOUND", "room": None, "self_name": name}
        try:
            peer = self._my_peer_info(name, False)
        except Exception as e:
            return {"ok": False, "error": f"NAT discovery failed: {e}", "room": None, "self_name": name}
        room, err = self.signaling.add_peer(room_id, peer)
        if err:
            return {"ok": False, "error": err, "room": None, "self_name": name}
        self._watch(room_id, len(room["participants"]))
        return {"ok": True, "error": None, "room": room, "self_name": name}

    def _watch(self, room_id, known):
        """Polls the fake server and notifies the UI about new participants (Firebase would push this)."""
        self._watch_stop.set()
        stop = self._watch_stop = threading.Event()

        def loop(count=known):
            while not stop.wait(1.0):
                room = self.signaling.get_room(room_id)
                if room and len(room["participants"]) > count:
                    for peer in room["participants"][count:]:
                        if self._listener:
                            self._listener(peer)
                    count = len(room["participants"])
        threading.Thread(target=loop, daemon=True).start()


def run_demo(app_cls, use_stun=False):
    app = app_cls(MockMeetingManager(use_stun), window_title="P2P Video Conference (demo backend)")
    app.mainloop()
