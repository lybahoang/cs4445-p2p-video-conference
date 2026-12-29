"""Application settings and limits, kept in one place."""
import os

from dotenv import load_dotenv

MAX_MEMBERS = 5          # business rule BR2
MAX_TITLE_LENGTH = 50
MAX_NAME_LENGTH = 30
REQUEST_TIMEOUT = 10     # seconds before a Firebase request is abandoned

ROOM_ID_PATTERN = r"^[0-9a-f]{32}$"  # matches uuid.uuid4().hex
ICE_TIMEOUT = 15             # seconds before a peer connection attempt fails
TRANSACTION_MAX_RETRIES = 5  # retries on Firebase ETag conflicts (HTTP 412)
SIGNAL_POLL_INTERVAL = 0.3   # seconds between answer polling checks
STUN_SERVER = ("stun.l.google.com", 19302)
METRICS_CSV_PATH = "connection_metrics.csv"

# UC3: leaving a meeting
PING_INTERVAL = 2             # seconds between two PING packets
PEER_TIMEOUT = 6              # seconds of silence before a peer counts as gone
LEAVE_REPEATS = 3             # copies of the LEAVE packet, since UDP loses some
LEAVE_REPEAT_INTERVAL = 0.05  # seconds between those copies
LEAVE_TIMEOUT = 10            # seconds allowed for removing our Firebase data
# After a LEAVE, wait until the user has had time to remove their own data.
# Must be longer than LEAVE_TIMEOUT.
LEFTOVER_DELAY = 12
LEFTOVER_RETRY_INTERVAL = 5   # seconds between attempts to remove it for them

# UC4: chat. The waiting times are 0.5, 1, 2, 2 and 2 seconds.
CHAT_ACK_TIMEOUT = 0.5        # seconds to wait for the first ACK
CHAT_MAX_ACK_TIMEOUT = 2      # the time doubles per attempt, up to this limit
CHAT_MAX_ATTEMPTS = 5         # then the message counts as not delivered


def load_database_url() -> str:
    """Read the Firebase database URL from the environment or the .env file.

    Returns:
        The URL without a trailing slash.

    Raises:
        RuntimeError: if FIREBASE_DATABASE_URL is not set.
    """
    load_dotenv()
    url = os.getenv("FIREBASE_DATABASE_URL", "").strip().rstrip("/")
    if not url:
        raise RuntimeError("Set FIREBASE_DATABASE_URL in the .env file.")
    return url
