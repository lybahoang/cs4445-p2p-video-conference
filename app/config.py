"""Application settings and limits, kept in one place."""
import os

from dotenv import load_dotenv

MAX_MEMBERS = 5          # business rule BR2
MAX_TITLE_LENGTH = 50
MAX_NAME_LENGTH = 30
REQUEST_TIMEOUT = 10     # seconds before a Firebase request is abandoned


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
