"""Card-settled and mat-empty detection over successive frames (Section 5, M2).

A card is still when its corners move less than `still_px` (pixels of the detection image) over
`still_frames` frames in a row; the mat is empty when under `empty_fraction` of the frame differs
from the mat for `empty_frames` frames in a row. A hand, a moving card or a card touching the
frame edge is neither. A still card is matched once; the next match is armed only after the mat
has been seen empty. If the station is not ready for a new card (the previous one is still
pending), a settled card is held, and matched as soon as the station is ready, if it is still there.
"""

from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional

import numpy as np

from scanner.detect import Detection

EMPTY = "empty"        # mat seen empty: armed
CLEARING = "clearing"  # mat looks empty, not for long enough yet
MOVING = "moving"      # something on the mat that is not a still card (hand, card moving)
SETTLED = "settled"    # a still card, matched on this frame
HELD = "held"          # a still card, waiting for the station to be ready
WAITING = "waiting"    # the matched card is still there (lift it to scan the next)


@dataclass(frozen=True)
class StillSettings:
    still_px: float = 3.0
    still_frames: int = 3
    empty_fraction: float = 0.01
    empty_frames: int = 3

    @classmethod
    def from_config(cls, config: dict) -> "StillSettings":
        s = config.get("still", {})
        return cls(float(s.get("still_px", cls.still_px)), int(s.get("still_frames", cls.still_frames)),
                   float(s.get("empty_fraction", cls.empty_fraction)),
                   int(s.get("empty_frames", cls.empty_frames)))


class StillDetector:
    """Feeds on one Detection per frame and says when to match."""

    def __init__(self, settings: StillSettings = StillSettings()) -> None:
        self.settings = settings
        self.armed = True
        self.phase = EMPTY
        self._corners: Deque[np.ndarray] = deque(maxlen=max(1, settings.still_frames))
        self._empty_run = 0

    def _still(self) -> bool:
        if len(self._corners) < self.settings.still_frames:
            return False
        stack = np.stack(list(self._corners))
        return float(np.abs(stack - stack[-1]).max()) <= self.settings.still_px

    def update(self, det: Detection, ready: bool = True) -> str:
        """Takes the next frame's detection.

        Args:
            det (Detection): The frame's corners and foreground share.
            ready (bool): False while the previous card is pending: a settled card is held.

        Returns:
            str: The phase; SETTLED exactly once per arm, on the frame to match.
        """
        s = self.settings
        if det.foreground < s.empty_fraction:
            self._corners.clear()
            self._empty_run += 1
            if self._empty_run >= s.empty_frames:
                self.armed = True
                self.phase = EMPTY
            else:
                self.phase = CLEARING
            return self.phase
        self._empty_run = 0
        if det.corners is None:
            self._corners.clear()
            self.phase = MOVING
            return self.phase
        self._corners.append(np.asarray(det.corners, np.float32) * det.scale)
        if not self._still():
            self.phase = MOVING
        elif not self.armed:
            self.phase = WAITING
        elif not ready:
            self.phase = HELD
        else:
            self.armed = False
            self.phase = SETTLED
        return self.phase

    def rearm(self) -> None:
        """Lets the card on the mat be matched again (after it is discarded with the cancel key,
        or a card is undone while it is still on the mat)."""
        self.armed = True
