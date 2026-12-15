"""Reads generated PDF sheets in tests.

Text is read with poppler's `pdftotext` when it is installed; without it only the file
itself is checked (it exists and is a PDF), so the tests still run everywhere.
"""

import shutil
import subprocess
import unittest
from typing import Iterable, Optional

HAVE_PDFTOTEXT = shutil.which("pdftotext") is not None


def pdf_text(path: str) -> Optional[str]:
    """The PDF's text with all whitespace runs (including line wraps) folded to one space,
    or None when pdftotext is not installed."""
    if not HAVE_PDFTOTEXT:
        return None
    out = subprocess.run(["pdftotext", "-layout", path, "-"], capture_output=True, text=True, check=True).stdout
    return " ".join(out.split())


def assert_sheet(test: unittest.TestCase, path: str, contains: Iterable[str] = (), absent: Iterable[str] = ()) -> None:
    """Asserts the file is a PDF and, when its text can be read, what it does and does not say."""
    with open(path, "rb") as f:
        test.assertEqual(f.read(5), b"%PDF-", path)
    text = pdf_text(path)
    if text is None:
        return
    for needle in contains:
        test.assertIn(needle, text)
    for needle in absent:
        test.assertNotIn(needle, text)
