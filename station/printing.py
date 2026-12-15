"""Sends printable sheets to the station's printer through CUPS (`lp`).

The printer is named by SHEET_PRINTER in `.env` (`lpstat -p` lists the names); the computer
needs no default printer. Sheets print one-sided at actual size. Nothing here runs unless asked: the TUI
asks "Print now?" after building a pick sheet, and the CLI prints only with `--print`.
"""

import os
import shutil
import subprocess
from typing import Optional, Tuple

from dotenv import load_dotenv

load_dotenv()

PRINTER_ENV = "SHEET_PRINTER"
LP_TIMEOUT = 30  # seconds; lp only queues the job


def printer_name() -> str:
    """The CUPS printer named by SHEET_PRINTER ('' when unset)."""
    return os.getenv(PRINTER_ENV, "").strip()


def print_file(path: str, title: Optional[str] = None) -> Tuple[bool, str]:
    """Queues a file on the sheet printer, one-sided.

    Args:
        path (str): File to print (a PDF pick sheet).
        title (Optional[str]): Job name shown in the print queue; default the file name.

    Returns:
        Tuple[bool, str]: (queued, message for the user). Never raises: a failure leaves the
            file saved and says why.
    """
    name = printer_name()
    if not name:
        return False, f"No printer set: add {PRINTER_ENV}=<printer name> to .env (`lpstat -p` lists them)."
    if not os.path.isfile(path):
        return False, f"Nothing printed: file not found: {path}"
    lp = shutil.which("lp")
    if not lp:
        return False, "Nothing printed: lp (CUPS) is not installed."
    # Actual size, never "fit to page": a packing slip's address must land in the envelope window.
    cmd = [lp, "-d", name, "-o", "sides=one-sided", "-o", "print-scaling=none",
           "-t", title or os.path.basename(path), path]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=LP_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired) as e:
        return False, f"Printing failed: {e}"
    if out.returncode != 0:
        reason = (out.stderr or out.stdout).strip() or f"lp exited with code {out.returncode}"
        return False, f"Printing failed: {reason}"
    queued = out.stdout.strip()
    return True, f"Sent to {name}" + (f" ({queued})" if queued else "") + "."
