"""Speed test of the scanning pipeline on a deck folder (M3a: does the Pi 4 meet Section 4's ~1 s?).

Plays a deck as fast as it can be processed and times every step the station runs: decoding the
frame (fake camera only), detecting the card on the detection-size copy, drawing and encoding the
camera view, and, once per still card, the warp and the hash-and-rank. It also checks each match
against deck.json, so a speed-up that breaks matching shows. Nothing is written anywhere.

    MTG_MODE=dev python -m scanner.bench dev/decks/NEO-40 [--set NEO] [--detect-width 1152]

Settle to match is estimated as (still_frames - 1) camera frame intervals (the wait for the card to
be seen still) plus one frame's detection plus the warp and hash; the station's own `/api/timings`
measures it directly while the page is open. The ~1 s target also covers drawing the match on the
screen, which the page reports there (page_show).
"""

import argparse
import json
import sys
import time
from typing import Any, Dict, List, Optional

import cv2

from scanner import camera as camera_mod, detect, load_config, match, still, timing
from scanner.station import PREVIEW_QUALITY, PREVIEW_WIDTH

TARGET_S = 1.0


def run(folder: str, set_code: str, detect_width: Optional[int] = None, frames: Optional[int] = None,
        index: Optional[match.SetIndex] = None) -> Dict[str, Any]:
    """Times the pipeline over a deck.

    Args:
        folder (str): Deck folder (scanner.fakedeck, or recorded frames).
        set_code (str): Set whose hashes are matched against.
        detect_width (Optional[int]): Override `[detect] detect_width` (try a smaller one).
        frames (Optional[int]): Stop after this many frames.
        index (Optional[match.SetIndex]): Hashes to use (default: loaded from the database).

    Returns:
        Dict[str, Any]: 'steps' (timing.summarize per step), 'matches', 'right', 'wrong',
        'frames', 'frame_size', 'estimate' (settle to match, seconds) and 'health'.
    """
    config = load_config()
    if detect_width:
        config = {**config, "detect": {**config.get("detect", {}), "detect_width": int(detect_width)}}
    if index is None:
        from scanner import hashes
        index = hashes.load_set_index(set_code, config.get("match", {}).get("method", "phash16-v1"))
    if len(index) == 0:
        raise ValueError(f"{set_code} has no hashes (python -m scanner.hashes prepare {set_code})")
    matcher = match.Matcher(index, config)
    settings = detect.DetectSettings.from_config(config)
    detector = still.StillDetector(still.StillSettings.from_config(config))
    cam = camera_mod.FileCamera(folder, realtime=False)
    cards = cam.cards
    samples: Dict[str, List[float]] = {}
    right = wrong = n = 0
    size = None

    def add(step: str, seconds: float) -> None:
        samples.setdefault(step, []).append(seconds)

    while frames is None or n < frames:
        t0 = time.perf_counter()
        frame = cam.read()
        if frame is None:
            break
        n += 1
        t1 = time.perf_counter()
        add("decode", t1 - t0)
        image = frame.image
        size = image.shape[1], image.shape[0]
        det = detect.analyse(image, settings)
        t2 = time.perf_counter()
        add("detect", t2 - t1)
        if detector.update(det, ready=True) == still.SETTLED:
            crop = detect.warp_card(image, det.corners)
            t3 = time.perf_counter()
            result = matcher.match_card(crop, det.corners)
            t4 = time.perf_counter()
            add("warp", t3 - t2)
            add("hash_rank", t4 - t3)
            t2 = time.perf_counter()
            card = frame.info.get("card")
            want = cards[card]["scryfall_id"] if card is not None and card < len(cards) else None
            got = result.candidates[0].scryfall_id if result.candidates and result.status != match.NO_MATCH else None
            if want and cards[card].get("kind") == "in_set":
                right += got == want
                wrong += got != want
        h, w = image.shape[:2]
        scale = PREVIEW_WIDTH / w
        small = cv2.resize(image, (PREVIEW_WIDTH, round(h * scale)), interpolation=cv2.INTER_AREA)
        if det.corners is not None:
            cv2.polylines(small, [(det.corners * scale).astype("int32").reshape(-1, 1, 2)], True, (80, 220, 80), 2)
        cv2.imencode(".jpg", small, [cv2.IMWRITE_JPEG_QUALITY, PREVIEW_QUALITY])
        add("preview", time.perf_counter() - t2)
        add("frame_work", time.perf_counter() - t1)
    steps = {k: timing.summarize(v) for k, v in samples.items()}
    interval = 1.0 / cam.fps
    work = steps.get("frame_work", {}).get("median_ms", 0) / 1000.0
    estimate = None
    if "warp" in steps:
        # The camera cannot deliver frames faster than they are processed.
        interval = max(interval, work)
        estimate = ((detector.settings.still_frames - 1) * interval + steps["detect"]["median_ms"] / 1000.0
                    + steps["warp"]["median_ms"] / 1000.0 + steps["hash_rank"]["median_ms"] / 1000.0)
    return {"steps": steps, "matches": right + wrong, "right": right, "wrong": wrong, "frames": n,
            "frame_size": size, "detect_width": settings.detect_width, "camera_fps": cam.fps,
            "achievable_fps": round(1.0 / work, 1) if work else None, "estimate": estimate,
            "health": timing.pi_health()}


def report(r: Dict[str, Any]) -> str:
    """A short text report of run()'s result."""
    lines = [f"{r['frames']} frames of {r['frame_size'][0]}x{r['frame_size'][1]}, detection at "
             f"{r['detect_width']} px wide; {r['matches']} cards matched, {r['right']} right, {r['wrong']} wrong",
             f"{'step':<12}{'median':>9}{'p95':>9}{'max':>9}  (ms)"]
    for step in ("decode", "detect", "preview", "frame_work", "warp", "hash_rank"):
        s = r["steps"].get(step)
        if s:
            lines.append(f"{step:<12}{s['median_ms']:>9.1f}{s['p95_ms']:>9.1f}{s['max_ms']:>9.1f}")
    lines.append(f"Frame work (detect + camera view) allows about {r['achievable_fps']} fps "
                 f"(the camera runs at {r['camera_fps']:g}; decode is the fake camera's own cost).")
    if r["estimate"] is not None:
        verdict = "within" if r["estimate"] <= TARGET_S else "OVER"
        lines.append(f"Settle to match, estimated: {r['estimate']:.2f} s ({verdict} the {TARGET_S:g} s target, "
                     "before the page draws it)")
    h = r["health"]
    if h["temp_c"] is not None or h["throttled"] is not None:
        lines.append(f"Pi: {h['temp_c']} °C, throttled={h['throttled']} {', '.join(h['throttle_flags'])}".rstrip())
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Time the scanning pipeline on a deck folder.")
    ap.add_argument("deck", help="deck folder, e.g. dev/decks/NEO-40")
    ap.add_argument("--set", default=None, help="set to match against (default: the deck's first card's set)")
    ap.add_argument("--detect-width", type=int, default=None, help="override [detect] detect_width")
    ap.add_argument("--frames", type=int, default=None, help="stop after this many frames")
    ap.add_argument("--json", action="store_true", help="print the result as JSON")
    args = ap.parse_args(argv)
    set_code = args.set
    if not set_code:
        deck = camera_mod.load_deck(args.deck)
        sets = [c.get("set") for c in deck["cards"] if c.get("kind") == "in_set"]
        if not sets:
            print("Give --set: the deck has no deck.json cards.", file=sys.stderr)
            return 1
        set_code = sets[0]
    try:
        result = run(args.deck, set_code, args.detect_width, args.frames)
    except (ValueError, FileNotFoundError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2) if args.json else report(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
