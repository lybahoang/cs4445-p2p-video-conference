"""
UI module - Phase 1 (Dot 1): create a meeting room and join an existing room.

Responsibility (from the module table): receive user actions and display information.
The UI does NOT talk to Firebase or STUN directly. It only calls the Meeting Manager:

    meeting_manager.createMeeting(title, name)   -> result dict
    meeting_manager.joinMeeting(room_id, name)   -> result dict
    meeting_manager.set_participant_joined_listener(callback)

Result dict returned by createMeeting / joinMeeting:
    {
        "ok": bool,
        "error": None | "ROOM_NOT_FOUND" | "ROOM_FULL" | "<other message>",
        "room": None | {
            "room_id": str,
            "title": str,
            "participants": [
                {"name": str, "public_addr": "ip:port", "private_addr": "ip:port", "is_host": bool},
                ...
            ],
        },
        "self_name": str,   # name of the local user
    }
When createMeeting fails, "room" holds whatever information is currently on the Signaling Server
(may be partial), so the UI can display it.

The listener callback receives one peer dict (same shape as an item of "participants").
It may be called from any thread; the UI moves it to the Tk thread itself.

Run a demo with a fake Meeting Manager:  python ui.py --demo
"""

import queue
import threading
import tkinter as tk
from tkinter import ttk

MAX_PARTICIPANTS = 5

ERROR_TEXT = {
    "ROOM_NOT_FOUND": "Room does not exist. Please check the room ID.",
    "ROOM_FULL": f"Room is full ({MAX_PARTICIPANTS}/{MAX_PARTICIPANTS} people). You cannot join this meeting.",
}


class MeetingApp(tk.Tk):
    def __init__(self, meeting_manager, window_title="P2P Video Conference"):
        super().__init__()
        self.mm = meeting_manager
        self.title(window_title)
        self.geometry("720x480")
        self.minsize(640, 420)

        # events coming from other threads (Meeting Manager / Signaling Client) go through this queue
        self._events = queue.Queue()
        self.after(100, self._poll_events)
        self.mm.set_participant_joined_listener(lambda peer: self._events.put(("peer_joined", peer)))

        style = ttk.Style(self)
        style.configure("Title.TLabel", font=("Segoe UI", 16, "bold"))
        style.configure("Error.TLabel", foreground="#b00020")

        container = ttk.Frame(self, padding=16)
        container.pack(fill="both", expand=True)
        container.columnconfigure(0, weight=1)
        container.rowconfigure(0, weight=1)

        self.frames = {}
        for cls in (HomeFrame, CreateFrame, JoinFrame, RoomFrame):
            frame = cls(container, self)
            frame.grid(row=0, column=0, sticky="nsew")
            self.frames[cls.__name__] = frame
        self.show("HomeFrame")

    def show(self, name):
        frame = self.frames[name]
        if hasattr(frame, "on_show"):
            frame.on_show()
        frame.tkraise()

    # --- run a blocking Meeting Manager call in a worker thread so the window does not freeze ---
    def run_async(self, func, args, on_done):
        def worker():
            try:
                result = func(*args)
            except Exception as e:  # unexpected error from lower modules
                result = {"ok": False, "error": str(e), "room": None}
            self._events.put(("done", (on_done, result)))
        threading.Thread(target=worker, daemon=True).start()

    def _poll_events(self):
        try:
            while True:
                kind, data = self._events.get_nowait()
                if kind == "done":
                    callback, result = data
                    callback(result)
                elif kind == "peer_joined":
                    self.frames["RoomFrame"].add_participant(data)
        except queue.Empty:
            pass
        self.after(100, self._poll_events)


class HomeFrame(ttk.Frame):
    def __init__(self, parent, app):
        super().__init__(parent)
        self.columnconfigure(0, weight=1)
        ttk.Label(self, text="P2P Video Conference", style="Title.TLabel").grid(row=0, column=0, pady=(40, 8))
        ttk.Label(self, text="Create a new meeting or join an existing one").grid(row=1, column=0, pady=(0, 24))
        ttk.Button(self, text="Create new meeting", width=28,
                   command=lambda: app.show("CreateFrame")).grid(row=2, column=0, pady=6, ipady=4)
        ttk.Button(self, text="Join a meeting", width=28,
                   command=lambda: app.show("JoinFrame")).grid(row=3, column=0, pady=6, ipady=4)


class _FormFrame(ttk.Frame):
    """Shared layout for the create / join forms."""

    def __init__(self, parent, app, heading, fields, submit_text):
        super().__init__(parent)
        self.app = app
        self.columnconfigure(1, weight=1)
        ttk.Label(self, text=heading, style="Title.TLabel").grid(row=0, column=0, columnspan=2, sticky="w", pady=(0, 16))

        self.vars = {}
        for i, (key, label) in enumerate(fields, start=1):
            ttk.Label(self, text=label).grid(row=i, column=0, sticky="w", padx=(0, 12), pady=6)
            var = tk.StringVar()
            entry = ttk.Entry(self, textvariable=var)
            entry.grid(row=i, column=1, sticky="ew", pady=6)
            entry.bind("<Return>", lambda _e: self.submit())
            self.vars[key] = var
            if i == 1:
                self.first_entry = entry

        row = len(fields) + 1
        self.status = ttk.Label(self, text="", style="Error.TLabel", wraplength=560, justify="left")
        self.status.grid(row=row, column=0, columnspan=2, sticky="w", pady=(8, 0))

        buttons = ttk.Frame(self)
        buttons.grid(row=row + 1, column=0, columnspan=2, sticky="e", pady=(16, 0))
        self.back_btn = ttk.Button(buttons, text="Back", command=lambda: app.show("HomeFrame"))
        self.back_btn.pack(side="left", padx=4)
        self.submit_btn = ttk.Button(buttons, text=submit_text, command=self.submit)
        self.submit_btn.pack(side="left", padx=4)

        self.progress = ttk.Progressbar(self, mode="indeterminate")

    def on_show(self):
        for var in self.vars.values():
            var.set("")
        self.status.config(text="")
        self.first_entry.focus_set()

    def values(self):
        return {k: v.get().strip() for k, v in self.vars.items()}

    def set_busy(self, busy, text=""):
        state = "disabled" if busy else "normal"
        self.submit_btn.config(state=state)
        self.back_btn.config(state=state)
        self.status.config(text=text, style="TLabel" if busy else "Error.TLabel")
        if busy:
            self.progress.grid(row=99, column=0, columnspan=2, sticky="ew", pady=(12, 0))
            self.progress.start(12)
        else:
            self.progress.stop()
            self.progress.grid_remove()


class CreateFrame(_FormFrame):
    def __init__(self, parent, app):
        super().__init__(parent, app, "Create new meeting",
                         [("title", "Meeting title"), ("name", "Your name")], "Create room")

    def submit(self):
        v = self.values()
        if not v["title"] or not v["name"]:
            self.status.config(text="Please enter both the meeting title and your name.")
            return
        self.set_busy(True, "Discovering public/private address and creating room...")
        self.app.run_async(self.app.mm.createMeeting, (v["title"], v["name"]), self._on_result)

    def _on_result(self, result):
        self.set_busy(False)
        room_frame = self.app.frames["RoomFrame"]
        if result.get("ok"):
            room_frame.load(result, is_host=True)
            self.app.show("RoomFrame")
        else:
            # creating the room had a problem: show the error and the info currently on the Signaling Server
            room_frame.load(result, is_host=True, error=result.get("error") or "Unknown error")
            self.app.show("RoomFrame")


class JoinFrame(_FormFrame):
    def __init__(self, parent, app):
        super().__init__(parent, app, "Join a meeting",
                         [("room_id", "Room ID"), ("name", "Your name")], "Join room")

    def submit(self):
        v = self.values()
        if not v["room_id"] or not v["name"]:
            self.status.config(text="Please enter both the room ID and your name.")
            return
        self.set_busy(True, "Joining room...")
        self.app.run_async(self.app.mm.joinMeeting, (v["room_id"], v["name"]), self._on_result)

    def _on_result(self, result):
        self.set_busy(False)
        if result.get("ok"):
            self.app.frames["RoomFrame"].load(result, is_host=False)
            self.app.show("RoomFrame")
        else:
            err = result.get("error") or "Unknown error"
            self.status.config(text=ERROR_TEXT.get(err, f"Cannot join room: {err}"))


class RoomFrame(ttk.Frame):
    COLUMNS = (("name", "Name", 140), ("role", "Role", 70),
               ("public_addr", "Public IP:Port", 170), ("private_addr", "Private IP:Port", 170))

    def __init__(self, parent, app):
        super().__init__(parent)
        self.app = app
        self.self_name = ""
        self.columnconfigure(0, weight=1)
        self.rowconfigure(4, weight=1)

        self.heading = ttk.Label(self, text="", style="Title.TLabel")
        self.heading.grid(row=0, column=0, sticky="w")

        self.error_label = ttk.Label(self, text="", style="Error.TLabel", wraplength=660, justify="left")
        self.error_label.grid(row=1, column=0, sticky="w")

        info = ttk.LabelFrame(self, text="Meeting information", padding=8)
        info.grid(row=2, column=0, sticky="ew", pady=(8, 8))
        info.columnconfigure(1, weight=1)
        self.info_vars = {}
        for i, (key, label) in enumerate((("title", "Title"), ("room_id", "Room ID"), ("count", "Participants"))):
            ttk.Label(info, text=label + ":").grid(row=i, column=0, sticky="w", padx=(0, 8))
            var = tk.StringVar()
            # read-only entry so the user can select and copy the room ID
            e = ttk.Entry(info, textvariable=var, state="readonly")
            e.grid(row=i, column=1, sticky="ew", pady=2)
            self.info_vars[key] = var
        ttk.Button(info, text="Copy room ID", command=self.copy_room_id).grid(row=1, column=2, padx=(8, 0))

        ttk.Label(self, text="Participants and connection information").grid(row=3, column=0, sticky="w")
        table_box = ttk.Frame(self)
        table_box.grid(row=4, column=0, sticky="nsew")
        table_box.columnconfigure(0, weight=1)
        table_box.rowconfigure(0, weight=1)
        self.table = ttk.Treeview(table_box, columns=[c[0] for c in self.COLUMNS], show="headings", height=5)
        for key, text, width in self.COLUMNS:
            self.table.heading(key, text=text)
            self.table.column(key, width=width, anchor="w")
        self.table.grid(row=0, column=0, sticky="nsew")
        sb = ttk.Scrollbar(table_box, orient="vertical", command=self.table.yview)
        sb.grid(row=0, column=1, sticky="ns")
        self.table.configure(yscrollcommand=sb.set)

        ttk.Label(self, text="Notifications").grid(row=5, column=0, sticky="w", pady=(8, 0))
        self.log = tk.Text(self, height=4, state="disabled", wrap="word")
        self.log.grid(row=6, column=0, sticky="ew")

        ttk.Button(self, text="Back to home", command=lambda: app.show("HomeFrame")).grid(row=7, column=0, sticky="e", pady=(8, 0))

    def load(self, result, is_host, error=None):
        room = result.get("room") or {}
        self.self_name = result.get("self_name", "")
        self.table.delete(*self.table.get_children())
        self._clear_log()

        if error:
            self.heading.config(text="Problem while creating the room")
            self.error_label.config(text=f"Error: {error}\nInformation currently on the Signaling Server is shown below.")
        else:
            self.heading.config(text="Meeting created" if is_host else "Joined meeting")
            self.error_label.config(text="")

        self.info_vars["title"].set(room.get("title") or "(not on server)")
        self.info_vars["room_id"].set(room.get("room_id") or "(not on server)")
        for peer in room.get("participants", []):
            self._insert(peer)
        self._update_count()

        if not error:
            if is_host:
                self._write_log("Room created. Share the room ID so others can join.")
            else:
                others = [p["name"] for p in room.get("participants", []) if p.get("name") != self.self_name]
                self._write_log("People currently in the room: " + (", ".join(others) if others else "none"))

    def add_participant(self, peer):
        """Called when the Signaling Server notifies that a new peer joined."""
        self._insert(peer)
        self._update_count()
        self._write_log(f"{peer.get('name')} joined. Public: {peer.get('public_addr')}  Private: {peer.get('private_addr')}")

    def copy_room_id(self):
        rid = self.info_vars["room_id"].get()
        self.clipboard_clear()
        self.clipboard_append(rid)
        self._write_log("Room ID copied to clipboard.")

    # --- helpers ---
    def _insert(self, peer):
        name = peer.get("name", "")
        if name and name == self.self_name:
            name += " (you)"
        role = "Host" if peer.get("is_host") else "Member"
        self.table.insert("", "end", values=(name, role, peer.get("public_addr", ""), peer.get("private_addr", "")))

    def _update_count(self):
        self.info_vars["count"].set(f"{len(self.table.get_children())}/{MAX_PARTICIPANTS}")

    def _write_log(self, text):
        self.log.config(state="normal")
        self.log.insert("end", "- " + text + "\n")
        self.log.see("end")
        self.log.config(state="disabled")

    def _clear_log(self):
        self.log.config(state="normal")
        self.log.delete("1.0", "end")
        self.log.config(state="disabled")


if __name__ == "__main__":
    import sys
    if "--demo" in sys.argv:
        from mock_backend import run_demo
        run_demo(MeetingApp, use_stun="--stun" in sys.argv)
    else:
        print("Usage: python ui.py --demo [--stun]")
        print("In the real app, create MeetingApp(meeting_manager).mainloop() from main.py.")
