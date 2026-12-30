"""Scanning station: reference hashes, card detection and matching (Sections 4-5 of the design document).

Run the command-line tools from the repository root, e.g. `python -m scanner.hashes prepare NEO`.
"""

import os
import tomllib
from typing import Any, Dict

from station import CONFIG_DIR, ROOT

CONFIG_PATH = os.path.join(CONFIG_DIR, "scanner.toml")
CACHE_DIR = os.path.join(ROOT, "cache", "scryfall")


def load_config(path: str = CONFIG_PATH) -> Dict[str, Any]:
    """Reads config/scanner.toml.

    Args:
        path (str): Settings file to read.

    Returns:
        Dict[str, Any]: The parsed settings.
    """
    with open(path, "rb") as f:
        return tomllib.load(f)
