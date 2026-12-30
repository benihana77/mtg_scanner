"""Step timings and Pi health for the M3a speed test (Section 4's ~1 s from settle to match).

The station records how long each step takes (`Timings.add`) and serves a summary at
`/api/timings`; `python -m scanner.bench` times the same steps on a deck folder without the web app.
On a Raspberry Pi, `pi_health` adds the SoC temperature and the firmware's throttling flags, which
say whether the heatsink and fan are enough (Section 2: a case only if it throttles).
"""

import os
import subprocess
import threading
from collections import deque
from typing import Any, Deque, Dict, Optional

import numpy as np

KEEP = 300   # recent samples kept per step

# Bits of `vcgencmd get_throttled` (Raspberry Pi firmware).
THROTTLE_BITS = {0: "under-voltage now", 1: "ARM frequency capped now", 2: "throttled now",
                 3: "soft temperature limit now", 16: "under-voltage since boot",
                 17: "frequency capped since boot", 18: "throttled since boot",
                 19: "soft temperature limit since boot"}


class Timings:
    """Recent durations per step, thread-safe."""

    def __init__(self, keep: int = KEEP) -> None:
        self._keep = keep
        self._samples: Dict[str, Deque[float]] = {}
        self._lock = threading.Lock()

    def add(self, step: str, seconds: float) -> None:
        """Records one duration (seconds) for `step`."""
        with self._lock:
            self._samples.setdefault(step, deque(maxlen=self._keep)).append(float(seconds))

    def summary(self) -> Dict[str, Dict[str, float]]:
        """Per step: count, median, 95th percentile and worst, in milliseconds."""
        with self._lock:
            copies = {k: list(v) for k, v in self._samples.items()}
        return {k: summarize(v) for k, v in sorted(copies.items()) if v}


def summarize(seconds: list) -> Dict[str, float]:
    """Count, median, 95th percentile and worst of durations in seconds, in milliseconds."""
    a = np.asarray(seconds, dtype=np.float64) * 1000.0
    return {"n": int(a.size), "median_ms": round(float(np.median(a)), 1),
            "p95_ms": round(float(np.percentile(a, 95)), 1), "max_ms": round(float(a.max()), 1)}


def _read(path: str) -> Optional[str]:
    try:
        with open(path, encoding="ascii") as f:
            return f.read().strip()
    except OSError:
        return None


def pi_health() -> Dict[str, Any]:
    """SoC temperature (°C), throttling flags and load average; empty fields off a Pi."""
    out: Dict[str, Any] = {"temp_c": None, "throttled": None, "throttle_flags": [], "load": None}
    raw = _read("/sys/class/thermal/thermal_zone0/temp")
    if raw and raw.lstrip("-").isdigit():
        out["temp_c"] = round(int(raw) / 1000.0, 1)
    try:
        res = subprocess.run(["vcgencmd", "get_throttled"], capture_output=True, text=True, timeout=2)
        if res.returncode == 0 and "=" in res.stdout:
            value = int(res.stdout.strip().split("=", 1)[1], 16)
            out["throttled"] = hex(value)
            out["throttle_flags"] = [name for bit, name in THROTTLE_BITS.items() if value & (1 << bit)]
    except (OSError, ValueError, subprocess.TimeoutExpired):
        pass
    try:
        out["load"] = [round(x, 2) for x in os.getloadavg()]
    except OSError:
        pass
    return out
