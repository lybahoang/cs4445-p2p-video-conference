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
# Camera. One image of this size is about 10-20 KB. It is sent once to every
# other peer, so 4 receivers need 4 times the upload bandwidth.
CAMERA_INDEX = 0              # 0 = the default camera of the computer
CAMERA_WIDTH = 480            # larger images are scaled down to this size
CAMERA_HEIGHT = 360
CAMERA_FPS = 12               # images sent per second
CAMERA_JPEG_QUALITY = 50      # 0 (small file) to 100 (best picture)
CAMERA_STOP_TIMEOUT = 2       # seconds to wait for a camera that hangs
CAMERA_GRAB_PAUSE = 0.005     # seconds between two reads of the camera
CAMERA_MAX_FAILURES = 10      # failed reads in a row before we give up
CAMERA_RETRY_PAUSE = 0.05     # seconds to wait after a failed read
CAMERA_METRICS_CSV_PATH = "camera_metrics.csv"
MEDIA_STATE_INTERVAL = 2      # seconds between two MEDIA_STATE packets

# UC5: microphone. 20 ms of sound = 320 numbers = 640 bytes, so one piece fits
# into one packet. That makes 50 packets per second for every other person.
AUDIO_SAMPLE_RATE = 16000     # numbers per second, enough for clear speech
AUDIO_PIECE_SAMPLES = 320     # 20 ms
AUDIO_WAIT_PIECES = 3         # 60 ms in the queue before we start to play
AUDIO_MAX_PIECES = 10         # more than this (200 ms) -> skip old sound
MICROPHONE_TIMEOUT = 2        # seconds without data -> turn the microphone off
AUDIO_CLOSE_TIMEOUT = 2       # seconds to wait for a sound driver that hangs
AUDIO_METRICS_CSV_PATH = "audio_metrics.csv"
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
