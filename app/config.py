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

# UC7: screen sharing
MEDIA_STATE_INTERVAL = 2.0        # seconds between periodic MEDIA_STATE sends
SCREEN_FPS = 5                    # captured images per second
SCREEN_MAX_WIDTH = 1280           # never upscale; downscale wider monitors
SCREEN_JPEG_QUALITY = 50          # starting (and maximum) JPEG quality
SCREEN_JPEG_MIN_QUALITY = 15      # lowest quality tried for oversized frames
SCREEN_TARGET_BYTES = 100 * 1024  # lower quality above 100 KB per image
SCREEN_QUALITY_STEP_DOWN = 5      # quality drop when an image exceeds target
SCREEN_QUALITY_STEP_UP = 2        # slow recovery when images stay small
SCREEN_QUALITY_RECOVER_RATIO = 0.7  # raise quality below 70% of target size
SCREEN_UNCHANGED_INTERVAL = 1.0   # resend an unchanged JPEG at most every 1 s
SCREEN_PACING_RATIO = 0.8         # spread fragments over 80% of frame period
# Group paced sends into ~20 ms slots because Windows timers are ~15 ms coarse.
SCREEN_PACING_STEP = 0.02
# Reject absurd decoded dimensions to prevent memory exhaustion on bad JPEGs.
SCREEN_MAX_DECODE_WIDTH = 7680
SCREEN_MAX_DECODE_HEIGHT = 4320
SCREEN_MAX_DECODE_PIXELS = SCREEN_MAX_DECODE_WIDTH * SCREEN_MAX_DECODE_HEIGHT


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
