"""Drawn stand-in cards for the scanner tests (no Scryfall images in the repository)."""

import cv2
import numpy as np


def drawn_card(seed: int, size: tuple = (672, 936)) -> np.ndarray:
    """A card-like BGR image, different for every seed: black border, title bar, art, text box."""
    w, h = size
    rng = np.random.default_rng(seed)
    card = np.full((h, w, 3), 18, np.uint8)
    bx, by = round(w * 0.045), round(h * 0.035)
    frame_colour = [int(v) for v in rng.integers(90, 220, 3)]
    cv2.rectangle(card, (bx, by), (w - bx, h - by), frame_colour, -1)
    cv2.rectangle(card, (bx * 2, by * 2), (w - bx * 2, round(h * 0.11)), (230, 230, 225), -1)
    art = cv2.GaussianBlur(rng.integers(0, 255, (h // 8, w // 8, 3), dtype=np.uint8), (0, 0), 1.5)
    art = cv2.resize(art, (w - bx * 4, round(h * 0.45)), interpolation=cv2.INTER_CUBIC)
    y0 = round(h * 0.12)
    card[y0:y0 + art.shape[0], bx * 2:bx * 2 + art.shape[1]] = art
    for _ in range(int(rng.integers(3, 7))):
        c = [int(v) for v in rng.integers(0, 255, 3)]
        cv2.circle(card, (int(rng.integers(bx * 3, w - bx * 3)), int(rng.integers(y0 + 20, y0 + art.shape[0] - 20))),
                   int(rng.integers(20, 90)), c, -1)
    ty = round(h * 0.62)
    cv2.rectangle(card, (bx * 2, ty), (w - bx * 2, h - by * 3), (235, 232, 225), -1)
    for i in range(int(rng.integers(3, 8))):
        y = ty + 30 + i * 38
        if y > h - by * 4:
            break
        cv2.line(card, (bx * 3, y), (int(rng.integers(w // 3, w - bx * 3)), y), (40, 40, 40), 6)
    return card
