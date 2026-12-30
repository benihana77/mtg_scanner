"""The station's confirm log and saved crops (Section 5, M2).

Every confirm, set-aside and undo is one JSON line in `<data>/scanner/confirm_log.jsonl`
(`dev/scanner/` in dev mode). Each confirm and set-aside also saves the straightened card and a
detection-size copy of the frame under `crops/<session>/`, so normal use builds a labelled
real-photo library for tuning (M4) and for deciding whether auto-accept is safe.
"""

import datetime
import json
import os
import threading
from typing import Any, Dict, Optional

import cv2
import numpy as np

LOG_NAME = "confirm_log.jsonl"
CROP_QUALITY = 90
FRAME_QUALITY = 85


class ConfirmLog:
    """Appends events and saves crops in one folder."""

    def __init__(self, folder: str) -> None:
        self.folder = folder
        self.path = os.path.join(folder, LOG_NAME)
        self._lock = threading.Lock()

    def append(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """Adds one event (an 'at' time is added) and returns it."""
        line = {"at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"), **event}
        with self._lock:
            os.makedirs(self.folder, exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(json.dumps(line, default=str) + "\n")
                f.flush()
                os.fsync(f.fileno())
        return line

    def save_images(self, session_id: str, frame_number: Any, crop: Optional[np.ndarray],
                    frame: Optional[np.ndarray], detect_width: int = 1152) -> Dict[str, str]:
        """Saves the straightened card and a detection-size frame.

        Returns:
            Dict[str, str]: 'crop' and 'frame' paths relative to the log folder (missing ones left out).
        """
        out: Dict[str, str] = {}
        folder = os.path.join(self.folder, "crops", session_id)
        os.makedirs(folder, exist_ok=True)
        stem = f"{int(frame_number):06d}" if str(frame_number).isdigit() else str(frame_number)
        if crop is not None:
            p = os.path.join(folder, f"{stem}_card.jpg")
            cv2.imwrite(p, crop, [cv2.IMWRITE_JPEG_QUALITY, CROP_QUALITY])
            out["crop"] = os.path.relpath(p, self.folder)
        if frame is not None:
            h, w = frame.shape[:2]
            if w > detect_width:
                frame = cv2.resize(frame, (detect_width, round(h * detect_width / w)), interpolation=cv2.INTER_AREA)
            p = os.path.join(folder, f"{stem}_frame.jpg")
            cv2.imwrite(p, frame, [cv2.IMWRITE_JPEG_QUALITY, FRAME_QUALITY])
            out["frame"] = os.path.relpath(p, self.folder)
        return out

    def read(self) -> list:
        """Every event so far (for tests and reports)."""
        if not os.path.exists(self.path):
            return []
        with open(self.path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]
