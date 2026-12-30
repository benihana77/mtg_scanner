"""Scryfall card images: URLs, image versions and a local download cache.

Image URLs come from the mirror's full card objects (`scryfall_cards.raw`): `image_uris`, or the
first face's for double-faced cards (only front faces are hashed). The `?<timestamp>` at the end
of a URL changes when Scryfall replaces the image, so it is the image version stored with each
hash. Downloads are kept under `cache/scryfall/<size>/` (git-ignored, shared by dev and live
mode, since images do not belong to a mode), named by Scryfall ID and version, so a replaced
image is fetched again. The Pi keeps no copies (Section 4); this cache is for the home computer.
"""

import os
import time
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import cv2
import numpy as np
import requests
from dotenv import load_dotenv

from scanner import CACHE_DIR

load_dotenv()

HEADERS = {
    "User-Agent": os.getenv("SCRYFALL_USER_AGENT", "mtg_scanner/1.0"),
    "Accept": "image/*",
}
# Pause between downloads (Scryfall asks for 50-100 ms between requests).
DOWNLOAD_PAUSE = 0.1
RETRIES = 3


class ImageError(Exception):
    """A card image could not be found or downloaded."""


def image_url(raw: Dict[str, Any], size: str = "normal") -> str:
    """The front-face image URL of a Scryfall card object.

    Args:
        raw (Dict[str, Any]): Full Scryfall card object.
        size (str): Image size key (`normal`, `large`, ...).

    Returns:
        str: The URL, including its ?timestamp.

    Raises:
        ImageError: If the card has no image of that size.
    """
    uris = raw.get("image_uris") or ((raw.get("card_faces") or [{}])[0].get("image_uris")) or {}
    url = uris.get(size)
    if not url:
        raise ImageError(f"{raw.get('name', raw.get('id'))}: no {size} image")
    return url


def image_version(url: str) -> str:
    """The image version of a Scryfall image URL: its ?timestamp ('' if it has none)."""
    return urlparse(url).query


def cache_path(scryfall_id: str, url: str, size: str) -> str:
    """Where an image is kept in the cache."""
    ext = os.path.splitext(urlparse(url).path)[1] or ".jpg"
    version = image_version(url) or "0"
    return os.path.join(CACHE_DIR, size, f"{scryfall_id}-{version}{ext}")


_last_download = 0.0


def fetch(url: str, session: Optional[requests.Session] = None) -> bytes:
    """Downloads one image, pausing between downloads and retrying failures.

    Args:
        url (str): Image URL.
        session (Optional[requests.Session]): Session to reuse.

    Returns:
        bytes: The image file.

    Raises:
        ImageError: If every attempt fails.
    """
    global _last_download
    http = session or requests
    last_error: Optional[Exception] = None
    for attempt in range(RETRIES):
        wait = _last_download + DOWNLOAD_PAUSE - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        try:
            resp = http.get(url, headers=HEADERS, timeout=30)
            _last_download = time.monotonic()
            if resp.status_code == 429:
                time.sleep(float(resp.headers.get("Retry-After", 2 ** attempt)))
                continue
            resp.raise_for_status()
            return resp.content
        except requests.RequestException as e:
            _last_download = time.monotonic()
            last_error = e
            time.sleep(2 ** attempt)
    raise ImageError(f"download failed: {url}: {last_error}")


def decode(data: bytes) -> np.ndarray:
    """Decodes image bytes to a BGR array.

    Raises:
        ImageError: If the bytes are not an image.
    """
    img = cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR)
    if img is None:
        raise ImageError("not a readable image")
    return img


def card_image(scryfall_id: str, raw: Dict[str, Any], size: str = "normal",
               session: Optional[requests.Session] = None, use_cache: bool = True) -> np.ndarray:
    """A card's front-face image, from the cache or downloaded (and then cached).

    Args:
        scryfall_id (str): Scryfall ID.
        raw (Dict[str, Any]): Full Scryfall card object.
        size (str): Image size key.
        session (Optional[requests.Session]): Session to reuse for downloads.
        use_cache (bool): Read and write the local cache (the station passes False).

    Returns:
        np.ndarray: BGR image.
    """
    url = image_url(raw, size)
    path = cache_path(scryfall_id, url, size)
    if use_cache and os.path.exists(path):
        with open(path, "rb") as f:
            return decode(f.read())
    data = fetch(url, session)
    img = decode(data)
    if use_cache:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".part"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
    return img
