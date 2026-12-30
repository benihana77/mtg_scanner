"""Phone notifications through Pushover (https://pushover.net/api).

Set PUSHOVER_APP_TOKEN (the application's API token) and PUSHOVER_USER_KEY in `.env`. Without
both, nothing is sent. A failed notification is reported on stderr and never raised, so it
cannot affect the job that sent it. Messages must never contain buyer data.

    python -m station.notify        # send a test message to your phone
"""

import os
import sys

import requests
from dotenv import load_dotenv

load_dotenv()

API_URL = "https://api.pushover.net/1/messages.json"
MAX_MESSAGE = 1024  # Pushover's limits, in characters
MAX_TITLE = 250

QUIET = -1   # Shown without sound or vibration
NORMAL = 0   # Sound, unless Pushover's quiet hours are on


def _keys():
    return os.getenv("PUSHOVER_APP_TOKEN", "").strip(), os.getenv("PUSHOVER_USER_KEY", "").strip()


def is_configured() -> bool:
    """True if both Pushover keys are set."""
    return all(_keys())


def send(title: str, message: str, priority: int = NORMAL) -> bool:
    """Sends one notification.

    Args:
        title (str): Heading.
        message (str): Plain text; cut to Pushover's limit.
        priority (int): QUIET or NORMAL.

    Returns:
        bool: True if Pushover accepted it; False if it is not configured or failed (never raises).
    """
    if not is_configured():
        return False
    token, user = _keys()
    if len(message) > MAX_MESSAGE:
        message = message[: MAX_MESSAGE - 3] + "..."
    try:
        resp = requests.post(API_URL, data={"token": token, "user": user, "title": title[:MAX_TITLE],
                                            "message": message, "priority": priority}, timeout=15)
        if resp.status_code == 200:
            return True
        try:
            problem = "; ".join(resp.json().get("errors", []))
        except ValueError:
            problem = ""
        print(f"Pushover refused the notification: HTTP {resp.status_code} {problem}".rstrip(), file=sys.stderr)
    except requests.RequestException as e:
        print(f"Pushover could not be reached: {type(e).__name__}", file=sys.stderr)
    return False


def main() -> None:
    """Sends a test message."""
    if not is_configured():
        print("Pushover is not set up: add PUSHOVER_APP_TOKEN and PUSHOVER_USER_KEY to .env.")
        sys.exit(1)
    if not send("MTG station", "Test message: notifications are working."):
        sys.exit(1)
    print("Test message sent; check your phone.")


if __name__ == "__main__":
    main()
