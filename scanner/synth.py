"""Synthetic camera frames for testing the matcher without the rig (M1).

A frame imitates the Camera Module 3 looking down at a card on the mat: a frame of FRAME_SIZE
(the camera's 2x2-binned 2304 x 1296 mode) showing a textured, unevenly lit mat with the card
on it, its corners rounded. The card is turned and tilted in 3-D (a camera not quite square to
the mat), then the whole frame gets a colour cast, an exposure change, a glare spot on the card,
blur, sensor noise and JPEG compression. LEVELS gives the ranges for mild, moderate and harsh
frames.

Every frame comes from its own seed, so a frame is the same on every run and on any number of
worker processes. The source image should be a different Scryfall size (`large`) from the one
the reference hashes were made from (`normal`), so a test never matches a card against its
own pixels.
"""

import zlib
from dataclasses import dataclass
from typing import Dict, Optional, Sequence, Tuple

import cv2
import numpy as np

# Frame size (width, height): the Camera Module 3's 2x2-binned mode.
FRAME_SIZE: Tuple[int, int] = (2304, 1296)
# Corner radius of a real card, as a share of its width (about 3 mm of 63 mm).
CORNER_RADIUS = 0.047

MATS: Dict[str, Tuple[int, int, int]] = {
    "green": (70, 130, 60),    # planned mat (config/scanner.toml)
    "grey": (128, 128, 128),   # second choice
    "black": (28, 28, 28),     # the old plan, reported only
}


@dataclass(frozen=True)
class Level:
    """Ranges of one distortion level (each value is the largest amount; draws are uniform)."""

    card_height: Tuple[float, float]  # card height as a share of the frame height
    rotation: float      # degrees, either way
    tilt: float          # degrees of camera tilt, about both axes
    cast: float          # largest per-channel gain change (0.1 = +/-10%)
    exposure: float      # largest overall gain change
    glare: float         # peak brightness added by the glare spot (0-1 of full white)
    blur: float          # largest Gaussian blur sigma, pixels
    noise: float         # sensor noise sigma, grey levels
    jpeg: int            # JPEG quality


LEVELS: Dict[str, Level] = {
    "mild": Level((0.62, 0.75), 5, 2, 0.05, 0.10, 0.15, 0.8, 2.0, 92),
    "moderate": Level((0.55, 0.75), 12, 5, 0.12, 0.20, 0.40, 1.5, 4.0, 82),
    "harsh": Level((0.48, 0.75), 20, 10, 0.20, 0.35, 0.70, 2.5, 7.0, 65),
}


def frame_seed(*parts: object) -> int:
    """A stable seed from any values (the same on every run and every process)."""
    return zlib.crc32("|".join(str(p) for p in parts).encode())


def make_mat(rng: np.random.Generator, colour: Sequence[int],
             size: Tuple[int, int] = FRAME_SIZE) -> np.ndarray:
    """An empty mat: the colour, unevenly lit, with a fine fabric texture."""
    w, h = size
    base = np.empty((h, w, 3), np.float32)
    base[:] = colour
    yy, xx = np.mgrid[0:h, 0:w].astype(np.float32)
    cx, cy = rng.uniform(0.3, 0.7) * w, rng.uniform(0.3, 0.7) * h
    # Light falls off away from a centre near the middle: up to about 25% darker at the far corner.
    falloff = 1.0 - rng.uniform(0.05, 0.25) * (((xx - cx) / w) ** 2 + ((yy - cy) / h) ** 2)
    texture = cv2.GaussianBlur(rng.normal(0, 6, (h, w)).astype(np.float32), (0, 0), 1.2)
    return base * falloff[..., None] + texture[..., None]


def _card_quad(rng: np.random.Generator, level: Level, card_wh: Tuple[float, float],
               size: Tuple[int, int]) -> np.ndarray:
    """Where the card's corners land in the frame: tilted in 3-D, turned, placed."""
    cw, ch = card_wh
    pts = np.array([[-cw / 2, -ch / 2, 0], [cw / 2, -ch / 2, 0], [cw / 2, ch / 2, 0],
                    [-cw / 2, ch / 2, 0]], np.float64)
    ax, ay = np.radians(rng.uniform(-level.tilt, level.tilt, 2))
    rx = np.array([[1, 0, 0], [0, np.cos(ax), -np.sin(ax)], [0, np.sin(ax), np.cos(ax)]])
    ry = np.array([[np.cos(ay), 0, np.sin(ay)], [0, 1, 0], [-np.sin(ay), 0, np.cos(ay)]])
    p = pts @ (rx @ ry).T
    dist = ch * 2.6  # camera height: about 9 inches over a 3.5-inch card
    proj = p[:, :2] * dist / (dist + p[:, 2:3])
    a = np.radians(rng.uniform(-level.rotation, level.rotation))
    rot = np.array([[np.cos(a), -np.sin(a)], [np.sin(a), np.cos(a)]])
    proj = proj @ rot.T
    w, h = size
    span = proj.max(axis=0) - proj.min(axis=0)
    margin = np.maximum((np.array([w, h]) - span) / 2 - 10, 0)
    centre = np.array([w / 2, h / 2]) + rng.uniform(-1, 1, 2) * margin * 0.8
    return (proj + centre).astype(np.float32)


def _rounded_mask(w: int, h: int) -> np.ndarray:
    """A card-shaped mask with rounded corners."""
    r = max(1, round(CORNER_RADIUS * w))
    mask = np.zeros((h, w), np.uint8)
    cv2.rectangle(mask, (r, 0), (w - 1 - r, h - 1), 255, -1)
    cv2.rectangle(mask, (0, r), (w - 1, h - 1 - r), 255, -1)
    for cx, cy in ((r, r), (w - 1 - r, r), (w - 1 - r, h - 1 - r), (r, h - 1 - r)):
        cv2.circle(mask, (cx, cy), r, 255, -1, lineType=cv2.LINE_AA)
    return mask


def make_frame(card: np.ndarray, level: str, seed: int, mat: str = "green",
               size: Tuple[int, int] = FRAME_SIZE, shift: Tuple[float, float] = (0.0, 0.0),
               noise_seed: Optional[int] = None) -> Tuple[np.ndarray, np.ndarray]:
    """A synthetic camera frame of a card on the mat.

    Args:
        card (np.ndarray): Card image (BGR, portrait), e.g. Scryfall `large`.
        level (str): A key of LEVELS.
        seed (int): Frame seed (see frame_seed).
        mat (str): A key of MATS.
        size (Tuple[int, int]): Frame (width, height).
        shift (Tuple[float, float]): Moves the card by this many pixels (a card sliding on or
            off the mat: same pose, glare and lighting as the unshifted frame).
        noise_seed (Optional[int]): Seed for the sensor noise only, so frames of one card can
            differ the way successive camera frames do.

    Returns:
        Tuple[np.ndarray, np.ndarray]: The BGR uint8 frame, and the card's true corners
        (4 x 2, top-left, top-right, bottom-right, bottom-left).
    """
    lv = LEVELS[level]
    rng = np.random.default_rng(seed)
    w, h = size
    frame = make_mat(rng, MATS[mat], size)

    ch = rng.uniform(*lv.card_height) * h
    cw = ch * card.shape[1] / card.shape[0]
    quad = _card_quad(rng, lv, (cw, ch), size) + np.array(shift, np.float32)
    sh, sw = card.shape[:2]
    src = np.array([[0, 0], [sw - 1, 0], [sw - 1, sh - 1], [0, sh - 1]], np.float32)
    m = cv2.getPerspectiveTransform(src, quad)
    warped = cv2.warpPerspective(card, m, size, flags=cv2.INTER_LINEAR).astype(np.float32)
    alpha = cv2.warpPerspective(_rounded_mask(sw, sh), m, size, flags=cv2.INTER_LINEAR)
    alpha = (alpha.astype(np.float32) / 255.0)[..., None]
    frame = frame * (1 - alpha) + warped * alpha

    # Glare: a soft bright ellipse somewhere on the card.
    if lv.glare > 0:
        peak = rng.uniform(0.3, 1.0) * lv.glare * 255
        u, v = rng.uniform(0.15, 0.85, 2)
        gx, gy = cv2.perspectiveTransform(np.array([[[u * sw, v * sh]]], np.float32), m)[0, 0]
        sx, sy = rng.uniform(0.06, 0.18, 2) * cw
        yy, xx = np.mgrid[0:h, 0:w].astype(np.float32)
        spot = np.exp(-(((xx - gx) / sx) ** 2 + ((yy - gy) / sy) ** 2))
        frame += (peak * spot * alpha[..., 0])[..., None]

    gains = (1 + rng.uniform(-lv.exposure, lv.exposure)) * (1 + rng.uniform(-lv.cast, lv.cast, 3))
    frame *= gains.astype(np.float32)
    sigma = rng.uniform(0, lv.blur)
    if sigma > 0.2:
        frame = cv2.GaussianBlur(frame, (0, 0), sigma)
    noise_rng = rng if noise_seed is None else np.random.default_rng(noise_seed)
    frame += noise_rng.normal(0, lv.noise, frame.shape).astype(np.float32)
    frame = np.clip(frame, 0, 255).astype(np.uint8)
    ok, buf = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, lv.jpeg])
    if ok:
        frame = cv2.imdecode(buf, cv2.IMREAD_COLOR)
    return frame, quad
