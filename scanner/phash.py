"""Perceptual hash of a whole card (DCT pHash), the same on the home computer and the Pi.

A card image is first brought to the normalized card size (CARD_SIZE, Scryfall's `normal`
size), then trimmed by TRIM on every side so the rounded corners and small warp errors at the
edges are left out (the trim stays inside the black border, so the bottom text line is kept for
a possible later collector-number check). The hash is the classic pHash: grey, shrunk to
4 x hash_size pixels square, 2-D DCT, the hash_size x hash_size lowest frequencies compared
with their median, one bit each.

The method name (e.g. `phash16-v1`) is stored with every reference hash in `card_hashes`; any
change to this calculation must get a new name so old hashes are recalculated.
"""

from typing import Dict, Tuple

import cv2
import numpy as np

# Normalized card size, (width, height): Scryfall's `normal` image size.
CARD_SIZE: Tuple[int, int] = (488, 680)
# Share of the card cut from each side before hashing.
TRIM = 0.025

# Method name -> hash size (bits = hash_size squared).
METHODS: Dict[str, int] = {
    "phash16-v1": 16,  # 256 bits: the default
    "phash8-v1": 8,    # 64 bits: scored alongside for comparison
}


def normalize(card: np.ndarray) -> np.ndarray:
    """Resizes a card image (BGR, portrait) to CARD_SIZE.

    Args:
        card (np.ndarray): Card image, any size.

    Returns:
        np.ndarray: The card at CARD_SIZE.
    """
    if (card.shape[1], card.shape[0]) == CARD_SIZE:
        return card
    return cv2.resize(card, CARD_SIZE, interpolation=cv2.INTER_AREA)


def trimmed_grey(card: np.ndarray) -> np.ndarray:
    """The normalized card in grey, with TRIM cut from each side.

    Args:
        card (np.ndarray): Card image (BGR or grey), any size.

    Returns:
        np.ndarray: Grey uint8 image.
    """
    card = normalize(card)
    if card.ndim == 3:
        card = cv2.cvtColor(card, cv2.COLOR_BGR2GRAY)
    h, w = card.shape
    dx, dy = round(w * TRIM), round(h * TRIM)
    return card[dy:h - dy, dx:w - dx]


def phash(card: np.ndarray, hash_size: int = 16) -> bytes:
    """pHash of a card image.

    Args:
        card (np.ndarray): Card image (BGR or grey), any size; normalized and trimmed here.
        hash_size (int): Side of the DCT block kept; the hash has hash_size squared bits.

    Returns:
        bytes: The packed hash bits (hash_size squared / 8 bytes).
    """
    side = hash_size * 4
    small = cv2.resize(trimmed_grey(card), (side, side), interpolation=cv2.INTER_AREA)
    freq = cv2.dct(small.astype(np.float32))[:hash_size, :hash_size]
    bits = (freq > np.median(freq)).flatten()
    return np.packbits(bits).tobytes()


def hash_card(card: np.ndarray, method: str) -> bytes:
    """Hash of a card image by method name.

    Args:
        card (np.ndarray): Card image (BGR or grey).
        method (str): A key of METHODS.

    Returns:
        bytes: The packed hash.

    Raises:
        KeyError: If the method is unknown.
    """
    return phash(card, METHODS[method])


def distance(a: bytes, b: bytes) -> int:
    """Hamming distance between two packed hashes of the same method.

    Args:
        a (bytes): First hash.
        b (bytes): Second hash.

    Returns:
        int: Number of differing bits.
    """
    x = np.bitwise_xor(np.frombuffer(a, np.uint8), np.frombuffer(b, np.uint8))
    return int(np.bitwise_count(x).sum())
