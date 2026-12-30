"""Camera backends for the station (Section 5). M2 has FileCamera, which plays a deck folder; M3
adds the Pi camera behind the same interface.

A deck folder holds the frame images and, optionally, `deck.json` (written by scanner.fakedeck):

    {"fps": 10, "frames": [{"image": "frames/0001.jpg", "phase": "empty", "card": null}, ...],
     "cards": [...]}

Frames listed in deck.json may repeat an image (a card lying still for several frames). A folder
without deck.json plays its *.jpg / *.png files in name order, one frame each, which is how real
camera sequences recorded in M3 are replayed.
"""

import json
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import cv2
import numpy as np

DECK_FILE = "deck.json"
IMAGE_EXTS = (".jpg", ".jpeg", ".png")


@dataclass
class Frame:
    """One camera frame."""

    number: int          # 1-based frame number since the camera started
    image: np.ndarray    # BGR
    info: Dict[str, Any]  # what deck.json says about it (phase, card); empty for real cameras


class Camera:
    """A camera: read() returns the next frame, or None once there are no more."""

    fps: float = 10.0
    # A replayed recording waits for a session instead of playing past an empty start screen.
    replay: bool = False

    def read(self) -> Optional[Frame]:
        raise NotImplementedError

    def close(self) -> None:
        pass


def load_deck(folder: str) -> Dict[str, Any]:
    """A deck folder's frame list (deck.json, or the images in name order).

    Args:
        folder (str): Deck folder.

    Returns:
        Dict[str, Any]: 'fps', 'frames' (image paths made absolute) and 'cards' (may be empty).

    Raises:
        FileNotFoundError: If the folder has no deck.json and no images.
    """
    path = os.path.join(folder, DECK_FILE)
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            deck = json.load(f)
    else:
        names = sorted(n for n in os.listdir(folder) if n.lower().endswith(IMAGE_EXTS))
        deck = {"fps": 10, "frames": [{"image": n} for n in names], "cards": []}
    if not deck["frames"]:
        raise FileNotFoundError(f"{folder} has no frames")
    frames = [dict(fr, image=os.path.join(folder, fr["image"])) for fr in deck["frames"]]
    return {"fps": float(deck.get("fps", 10)), "frames": frames, "cards": deck.get("cards", [])}


class FileCamera(Camera):
    """Plays a deck folder at its frame rate (or as fast as it is read, with realtime=False)."""

    replay = True

    def __init__(self, folder: str, realtime: bool = True, loop: bool = False) -> None:
        """Opens a deck.

        Args:
            folder (str): Deck folder.
            realtime (bool): Wait between frames to keep the deck's frame rate.
            loop (bool): Start again after the last frame (otherwise read() returns None).
        """
        deck = load_deck(folder)
        self.folder = folder
        self.fps = deck["fps"]
        self.frames: List[Dict[str, Any]] = deck["frames"]
        self.cards: List[Dict[str, Any]] = deck["cards"]
        self.realtime = realtime
        self.loop = loop
        self.position = 0
        self._number = 0
        self._next_at = 0.0
        self._cached: Optional[tuple] = None   # (path, image): repeated frames are decoded once
        self._lock = threading.Lock()

    def __len__(self) -> int:
        return len(self.frames)

    def _image(self, path: str) -> np.ndarray:
        if self._cached and self._cached[0] == path:
            return self._cached[1]
        img = cv2.imread(path, cv2.IMREAD_COLOR)
        if img is None:
            raise FileNotFoundError(f"cannot read frame {path}")
        self._cached = (path, img)
        return img

    def read(self) -> Optional[Frame]:
        """The next frame, waiting for its time when realtime; None after the last frame."""
        with self._lock:
            if self.position >= len(self.frames):
                if not self.loop:
                    return None
                self.position = 0
            if self.realtime:
                now = time.monotonic()
                if now - self._next_at > 1.0:      # after a pause, start again at the deck's rate
                    self._next_at = now
                if self._next_at > now:
                    time.sleep(self._next_at - now)
                self._next_at = max(now, self._next_at) + 1.0 / self.fps
            info = self.frames[self.position]
            self.position += 1
            self._number += 1
            image = self._image(info["image"])
            return Frame(self._number, image, {k: v for k, v in info.items() if k != "image"})


def open_camera(spec: str, realtime: bool = True) -> Camera:
    """A camera from a command-line spec: `files:<deck folder>` (M3 adds `pi`).

    Raises:
        ValueError: For an unknown spec.
    """
    kind, _, arg = spec.partition(":")
    if kind == "files" and arg:
        return FileCamera(arg, realtime=realtime)
    raise ValueError(f"unknown camera {spec!r} (use files:<deck folder>)")
