"""Finds the card on the mat and straightens it (Section 4: boundary detection and warp).

The mat is one solid colour (planned: matte medium green, `[mat]` in config/scanner.toml). The
card is everything that is far from that colour: each pixel's distance from the mat colour in
Lab space (lightness weighted down, so an uneven light on the mat counts less than a change of
hue) is thresholded with Otsu's method, so a black border on a green mat and a white border
both stand out. The largest blob is the card. Its outline is reduced to four sides, a straight
line is fitted to each side, and the corners are where neighbouring lines meet: this puts the
corners where the card's rectangle is even though real corners are rounded.

Detection runs on a copy of the frame scaled to `detect_width`; the corners are scaled back
and the perspective warp uses the full frame, so the hash sees full detail.
"""

from dataclasses import dataclass
from typing import Optional, Sequence

import cv2
import numpy as np

from scanner.phash import CARD_SIZE

# Weight of lightness against hue in the mat-colour distance.
LIGHTNESS_WEIGHT = 0.8
# Lowest distance threshold Otsu may choose (keeps mat noise out on a nearly empty frame).
MIN_THRESHOLD = 12


@dataclass(frozen=True)
class DetectSettings:
    """Card detection settings (`[mat]` and `[detect]` in config/scanner.toml)."""

    mat_bgr: Sequence[int]
    detect_width: int = 1152
    min_area_fraction: float = 0.04
    max_area_fraction: float = 0.90

    @classmethod
    def from_config(cls, config: dict) -> "DetectSettings":
        """Builds the settings from a parsed config/scanner.toml."""
        d = config.get("detect", {})
        return cls(
            mat_bgr=tuple(config["mat"]["colour_bgr"]),
            detect_width=int(d.get("detect_width", 1152)),
            min_area_fraction=float(d.get("min_area_fraction", 0.04)),
            max_area_fraction=float(d.get("max_area_fraction", 0.90)),
        )


def _lab(bgr: np.ndarray) -> np.ndarray:
    """Lab image as float32 (L 0-100, a and b about -128..127)."""
    return cv2.cvtColor(bgr.astype(np.float32) / 255.0, cv2.COLOR_BGR2Lab)


def mat_distance(frame: np.ndarray, mat_bgr: Sequence[int]) -> np.ndarray:
    """Each pixel's distance from the mat colour, as uint8.

    Args:
        frame (np.ndarray): BGR frame.
        mat_bgr (Sequence[int]): Mat colour [b, g, r].

    Returns:
        np.ndarray: uint8 distance image, same height and width as the frame.
    """
    lab = _lab(frame)
    mat = _lab(np.array([[mat_bgr]], dtype=np.uint8))[0, 0]
    diff = lab - mat
    diff[..., 0] *= LIGHTNESS_WEIGHT
    return np.clip(np.sqrt((diff ** 2).sum(axis=2)), 0, 255).astype(np.uint8)


def sample_mat_colour(empty_frame: np.ndarray) -> list:
    """The mat colour of a frame showing only the empty mat (for setting `[mat]` in M3).

    Args:
        empty_frame (np.ndarray): BGR frame of the empty mat under the station's light.

    Returns:
        list: [b, g, r] median colour.
    """
    return [int(v) for v in np.median(empty_frame.reshape(-1, 3), axis=0)]


def _order_corners(pts: np.ndarray) -> np.ndarray:
    """Orders four points top-left, top-right, bottom-right, bottom-left (card upright)."""
    pts = pts.astype(np.float32)
    s = pts.sum(axis=1)
    d = pts[:, 1] - pts[:, 0]
    return np.array([pts[np.argmin(s)], pts[np.argmin(d)], pts[np.argmax(s)], pts[np.argmax(d)]],
                    dtype=np.float32)


def _quad(hull: np.ndarray) -> Optional[np.ndarray]:
    """Four corners approximating a convex outline, or None."""
    peri = cv2.arcLength(hull, True)
    for eps in (0.01, 0.02, 0.03, 0.05, 0.08):
        approx = cv2.approxPolyDP(hull, eps * peri, True)
        if len(approx) == 4:
            return approx.reshape(4, 2).astype(np.float32)
    return None


def _refine_corners(outline: np.ndarray, quad: np.ndarray) -> np.ndarray:
    """Fits a line to each side of the outline and returns where neighbouring lines meet.

    Points within 15% of a side's length from either end are left out of its fit, so the
    rounded corners do not bend the lines.
    """
    pts = outline.reshape(-1, 2).astype(np.float32)
    lines = []
    for i in range(4):
        a, b = quad[i], quad[(i + 1) % 4]
        ab = b - a
        length = float(np.hypot(*ab))
        if length < 1:
            return quad
        t = ((pts - a) @ ab) / (length ** 2)
        rel = pts - a
        dist = np.abs(ab[0] * rel[:, 1] - ab[1] * rel[:, 0]) / length
        side = pts[(t > 0.15) & (t < 0.85) & (dist < max(3.0, 0.03 * length))]
        if len(side) < 5:
            return quad
        vx, vy, x0, y0 = cv2.fitLine(side, cv2.DIST_HUBER, 0, 0.01, 0.01).flatten()
        lines.append((np.array([x0, y0]), np.array([vx, vy])))
    corners = []
    for i in range(4):
        (p1, d1), (p2, d2) = lines[i - 1], lines[i]
        m = np.array([d1, -d2]).T
        if abs(np.linalg.det(m)) < 1e-6:
            return quad
        s, _ = np.linalg.solve(m, p2 - p1)
        corners.append(p1 + s * d1)
    refined = np.array(corners, dtype=np.float32)
    # A fit that moved a corner far from the outline's corner is not trusted.
    if np.max(np.hypot(*(refined - quad).T)) > 0.1 * cv2.arcLength(quad.reshape(-1, 1, 2), True) / 4:
        return quad
    return refined


@dataclass
class Detection:
    """What one frame shows: the card's corners (if a whole card is found) and how much of the
    frame is not mat (the still detector's "mat empty" test)."""

    corners: Optional[np.ndarray]   # 4 x 2 full-frame corners, or None
    foreground: float               # share of the detection image that differs from the mat
    scale: float                    # detection image width / frame width


def analyse(frame: np.ndarray, settings: DetectSettings) -> Detection:
    """Finds the card's four corners in a frame, and the share of the frame that is not mat.

    Args:
        frame (np.ndarray): BGR frame of the mat.
        settings (DetectSettings): Mat colour and detection settings.

    Returns:
        Detection: corners in full-frame pixels, ordered top-left, top-right, bottom-right,
        bottom-left (None if no card-sized four-sided blob clear of the frame edge is found),
        the foreground share and the detection scale.
    """
    h, w = frame.shape[:2]
    scale = min(1.0, settings.detect_width / w)
    small = cv2.resize(frame, (round(w * scale), round(h * scale)), interpolation=cv2.INTER_AREA) \
        if scale < 1 else frame
    dist = cv2.GaussianBlur(mat_distance(small, settings.mat_bgr), (5, 5), 0)
    otsu, _ = cv2.threshold(dist, 0, 255, cv2.THRESH_BINARY + cv2.THRESH_OTSU)
    # The card covers well under half the frame, so the median and lower quartile are mat. Otsu
    # can split the card's own colours instead of card from mat (a frame colour close to the
    # mat's); the mat's spread caps it so the whole card stays in.
    p25, p50 = np.percentile(dist, (25, 50))
    mat_limit = p50 + 4 * (p50 - p25) + 6
    _, mask = cv2.threshold(dist, max(min(otsu, mat_limit), MIN_THRESHOLD), 255, cv2.THRESH_BINARY)
    kernel = cv2.getStructuringElement(cv2.MORPH_ELLIPSE, (7, 7))
    mask = cv2.morphologyEx(mask, cv2.MORPH_CLOSE, kernel, iterations=2)
    mask = cv2.morphologyEx(mask, cv2.MORPH_OPEN, kernel)
    foreground = float(np.count_nonzero(mask)) / mask.size
    none = Detection(None, foreground, scale)
    contours, _ = cv2.findContours(mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_NONE)
    if not contours:
        return none
    outline = max(contours, key=cv2.contourArea)
    area = cv2.contourArea(outline) / float(mask.shape[0] * mask.shape[1])
    if not settings.min_area_fraction <= area <= settings.max_area_fraction:
        return none
    # A blob touching the frame edge is a card partly out of view, a hand, or dark mat at the
    # edge: no card, rather than a wrong outline.
    x, y, bw, bh = cv2.boundingRect(outline)
    if x <= 1 or y <= 1 or x + bw >= mask.shape[1] - 1 or y + bh >= mask.shape[0] - 1:
        return none
    hull = cv2.convexHull(outline)
    quad = _quad(hull)
    if quad is None:
        return none
    quad = _order_corners(quad)
    corners = _refine_corners(outline, quad)
    return Detection(_order_corners(corners) / scale, foreground, scale)


def find_card(frame: np.ndarray, settings: DetectSettings) -> Optional[np.ndarray]:
    """The card's four corners in a frame (analyse's corners), or None."""
    return analyse(frame, settings).corners


def warp_card(frame: np.ndarray, corners: np.ndarray) -> np.ndarray:
    """Straightens the card to the normalized card size.

    Args:
        frame (np.ndarray): Full BGR frame.
        corners (np.ndarray): 4 x 2 corners from find_card.

    Returns:
        np.ndarray: The card, CARD_SIZE, upright.
    """
    w, h = CARD_SIZE
    target = np.array([[0, 0], [w - 1, 0], [w - 1, h - 1], [0, h - 1]], dtype=np.float32)
    m = cv2.getPerspectiveTransform(corners.astype(np.float32), target)
    return cv2.warpPerspective(frame, m, CARD_SIZE, flags=cv2.INTER_AREA)
