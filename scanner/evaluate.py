"""Measures matching on synthetic frames of a whole set (M1; real photos replace them in M4).

For every printing of the set, frames are made from its Scryfall `large` image (scanner.synth)
on each mat and at each level, and run through the station's chain: find the card, warp, hash
(every method in scanner.phash.METHODS), rank against the set's `card_hashes`. Each frame is
scored by exact printing. About 100 printings from other sets are matched too, to see how far
a card that is not in the set lands (the no-match cutoff).

Printings that pHash cannot tell apart by design are "near-twins": the same illustration in the
same frame (promo-stamped and neon-ink copies of a regular printing). They are reported on
their own and left out of the pass mark, because the operator picks them with `*`.

Pass mark: on the green mat, mild and moderate frames, twins excluded, with the default method:
the right printing is the top match for 95% of frames and in the top 3 for 99%.

CLI (needs the set prepared: python -m scanner.hashes prepare NEO):
    python -m scanner.evaluate NEO [--quick] [--frames 3] [--save-frames 20] [--workers 4]
Reports go to dev/scanner/ (dev mode) as eval_<SET>_<time>.txt and .csv.
"""

import argparse
import csv
import os
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import cv2
import numpy as np

from scanner import detect, images, phash, synth
from scanner.match import SetIndex
from station import mode

DEFAULT_METHOD = "phash16-v1"
PASS_TOP1 = 0.95
PASS_TOP3 = 0.99
OFFSET_SAMPLE = 100


@dataclass
class Printing:
    """A printing under test."""

    scryfall_id: str
    name: str
    number: str
    group: str
    twin: bool = False
    image_path: str = ""


@dataclass
class FrameResult:
    """One frame's outcome, for one method."""

    scryfall_id: str
    mat: str
    level: str
    k: int
    method: str
    in_set: bool
    detected: bool
    corner_error: Optional[float] = None
    rank: Optional[int] = None          # 1 = top match; None if not detected or not in set
    best_id: str = ""
    best_distance: Optional[int] = None
    true_distance: Optional[int] = None
    name_gap: Optional[int] = None
    detect_ms: float = 0.0
    hash_ms: float = 0.0
    rank_ms: float = 0.0


def group_of(raw: Dict[str, Any]) -> str:
    """The test group of a printing, from its Scryfall frame data."""
    effects = set(raw.get("frame_effects") or [])
    if raw.get("layout") in ("transform", "modal_dfc"):
        return "double-faced"
    if "extendedart" in effects:
        return "extended art"
    if raw.get("border_color") == "borderless":
        return "borderless"
    if "showcase" in effects:
        return "showcase"
    if raw.get("full_art"):
        return "full art"
    return "regular"


def twin_key(raw: Dict[str, Any]) -> Tuple:
    """Printings with the same key look the same to pHash (same art, same frame)."""
    face = raw if raw.get("illustration_id") else (raw.get("card_faces") or [{}])[0]
    return (face.get("illustration_id") or raw.get("id"), raw.get("border_color"),
            tuple(sorted(raw.get("frame_effects") or [])), bool(raw.get("full_art")),
            raw.get("frame"))


def mark_twins(printings: List[Printing], raws: Dict[str, Dict[str, Any]]) -> Dict[str, List[str]]:
    """Marks near-twins; returns each twin's group (all printings sharing its key)."""
    by_key: Dict[Tuple, List[str]] = defaultdict(list)
    for p in printings:
        by_key[twin_key(raws[p.scryfall_id])].append(p.scryfall_id)
    groups: Dict[str, List[str]] = {}
    for ids in by_key.values():
        if len(ids) > 1:
            for sid in ids:
                groups[sid] = ids
    for p in printings:
        p.twin = p.scryfall_id in groups
    return groups


# ---- Worker side --------------------------------------------------------------------------

_W: Dict[str, Any] = {}


def _init_worker(indexes: Dict[str, Tuple[List[str], List[bytes], Dict[str, str]]],
                 paths: Dict[str, str]) -> None:
    """Loads the set's indexes and image paths in a worker process."""
    _W["indexes"] = {m: SetIndex(m, ids, hs, names) for m, (ids, hs, names) in indexes.items()}
    _W["paths"] = paths
    cv2.setNumThreads(1)


def run_frame(task: Tuple[str, str, str, int, bool, int, str]) -> List[FrameResult]:
    """Makes one frame and matches it with every method.

    Args:
        task: (scryfall_id, mat, level, k, in_set, seed, save_path or '').

    Returns:
        List[FrameResult]: One result per method.
    """
    sid, mat, level, k, in_set, seed, save = task
    card = cv2.imread(_W["paths"][sid], cv2.IMREAD_COLOR)
    frame, truth = synth.make_frame(card, level, seed, mat)
    if save:
        cv2.imwrite(save, frame)
    t0 = time.perf_counter()
    # The station's mat colour is set from the real mat in M3; here it is the frame's own mat.
    corners = detect.find_card(frame, detect.DetectSettings(synth.MATS[mat]))
    warped = detect.warp_card(frame, corners) if corners is not None else None
    t1 = time.perf_counter()
    out = []
    for method, index in _W["indexes"].items():
        r = FrameResult(sid, mat, level, k, method, in_set, corners is not None,
                        detect_ms=(t1 - t0) * 1000)
        if warped is not None:
            r.corner_error = float(np.abs(corners - truth).max())
            h0 = time.perf_counter()
            q = phash.hash_card(warped, method)
            h1 = time.perf_counter()
            dist = index.distances(q)
            cands = index.rank(q, 5)
            r.name_gap = index.name_gap(cands, q)
            h2 = time.perf_counter()
            r.hash_ms, r.rank_ms = (h1 - h0) * 1000, (h2 - h1) * 1000
            r.best_id, r.best_distance = cands[0].scryfall_id, cands[0].distance
            if in_set and sid in index.ids:
                td = int(dist[index.ids.index(sid)])
                r.true_distance = td
                # Rank of the true printing: 1 + printings strictly closer (+ ties listed before it).
                order = [index.ids[i] for i in np.argsort(dist, kind="stable")]
                r.rank = order.index(sid) + 1
        out.append(r)
    return out


# ---- Scoring -------------------------------------------------------------------------------

def _pct(n: int, d: int) -> str:
    return f"{100.0 * n / d:5.1f}%" if d else "   - "


def score(rows: Iterable[FrameResult]) -> Dict[str, Any]:
    """Frames, detection, top-1 and top-3 of in-set frames."""
    rows = [r for r in rows if r.in_set]
    n = len(rows)
    return {
        "frames": n,
        "detected": sum(r.detected for r in rows),
        "top1": sum(r.rank == 1 for r in rows),
        "top3": sum(r.rank is not None and r.rank <= 3 for r in rows),
    }


def suggest_cutoffs(in_set: List[FrameResult], off_set: List[FrameResult],
                    names: Dict[str, str]) -> Dict[str, Any]:
    """Suggested no-match distance and ambiguity gap for config/scanner.toml."""
    right = [r.best_distance for r in in_set if r.rank == 1]
    offs = [r.best_distance for r in off_set if r.best_distance is not None]
    out: Dict[str, Any] = {}
    if right and offs:
        p99_in = int(np.percentile(right, 99))
        p1_off = int(np.percentile(offs, 1))
        out.update(p99_in=p99_in, p1_off=p1_off, min_off=min(offs), max_in=max(right))
        cutoff = (p99_in + p1_off) // 2 if p99_in < p1_off else p1_off - 1
        out["no_match_distance"] = cutoff
        out["in_set_rejected"] = sum(d > cutoff for d in right) / len(right)
        out["off_set_accepted"] = sum(d <= cutoff for d in offs) / len(offs)
    # Only a top match with another name than the true card counts as wrong here: printings of
    # the same name are told apart with `*`, so the gap is measured to the nearest other name.
    wrong = [r.name_gap for r in in_set if r.rank not in (None, 1) and r.name_gap is not None
             and names.get(r.best_id) != names.get(r.scryfall_id)]
    ok = [r.name_gap for r in in_set if r.rank == 1 and r.name_gap is not None]
    if wrong:
        gap = int(np.percentile(wrong, 95)) + 1
        out["ambiguous_gap"] = gap
        out["wrong_flagged"] = sum(g < gap for g in wrong) / len(wrong)
        out["right_flagged"] = sum(g < gap for g in ok) / len(ok) if ok else 0.0
    out["wrong_count"] = len(wrong)
    if ok:
        out["right_gap_p1"] = int(np.percentile(ok, 1))
    return out


def report(set_code: str, printings: Dict[str, Printing], twin_groups: Dict[str, List[str]],
           results: List[FrameResult], elapsed: float, args: argparse.Namespace) -> Tuple[str, bool]:
    """The text report and whether the pass mark is met."""
    lines = [f"Matching evaluation: {set_code} ({len(printings)} printings), "
             f"{datetime.now():%Y-%m-%d %H:%M}",
             f"Synthetic frames ({synth.FRAME_SIZE[0]}x{synth.FRAME_SIZE[1]}), seed {args.seed}, "
             f"{args.frames} per printing per level; run took {elapsed:.0f} s.", ""]
    in_set = [r for r in results if r.in_set]
    methods = sorted({r.method for r in results}, key=lambda m: m != DEFAULT_METHOD)

    lines.append("By mat and level (all printings; twins included)")
    lines.append(f"  {'method':<11} {'mat':<6} {'level':<9} {'frames':>6} {'found':>7} {'top-1':>7} {'top-3':>7}")
    for m in methods:
        for mat in args.mats:
            for lv in args.levels:
                s = score(r for r in in_set if r.method == m and r.mat == mat and r.level == lv)
                if s["frames"]:
                    lines.append(f"  {m:<11} {mat:<6} {lv:<9} {s['frames']:>6} "
                                 f"{_pct(s['detected'], s['frames'])} {_pct(s['top1'], s['frames'])} "
                                 f"{_pct(s['top3'], s['frames'])}")
    lines.append("")

    def base(m: str) -> List[FrameResult]:
        return [r for r in in_set if r.method == m and r.mat == "green" and r.level in ("mild", "moderate")]

    lines.append("By group (green mat, mild + moderate)")
    groups = sorted({p.group for p in printings.values()})
    for m in methods:
        for g in groups + ["near-twins"]:
            rows = [r for r in base(m) if (printings[r.scryfall_id].twin if g == "near-twins"
                                           else printings[r.scryfall_id].group == g
                                           and not printings[r.scryfall_id].twin)]
            s = score(rows)
            if s["frames"]:
                lines.append(f"  {m:<11} {g:<13} {s['frames']:>6} top-1 {_pct(s['top1'], s['frames'])} "
                             f"top-3 {_pct(s['top3'], s['frames'])}")
        twins = [r for r in base(m) if printings[r.scryfall_id].twin]
        if twins:
            inside = sum(r.best_id in twin_groups[r.scryfall_id] for r in twins)
            lines.append(f"  {m:<11} near-twins: best match within the twin group {_pct(inside, len(twins))}")
    lines.append("")

    passed = True
    lines.append(f"Pass mark ({DEFAULT_METHOD}, green, mild + moderate, twins excluded): "
                 f"top-1 >= {PASS_TOP1:.0%}, top-3 >= {PASS_TOP3:.0%}")
    s = score(r for r in base(DEFAULT_METHOD) if not printings[r.scryfall_id].twin)
    if s["frames"]:
        t1, t3 = s["top1"] / s["frames"], s["top3"] / s["frames"]
        passed = t1 >= PASS_TOP1 and t3 >= PASS_TOP3
        lines.append(f"  top-1 {t1:.1%}, top-3 {t3:.1%}: {'PASS' if passed else 'FAIL'}")
    else:
        passed = False
        lines.append("  no green mild/moderate frames: not measured")
    lines.append("")

    for m in methods:
        off = [r for r in results if not r.in_set and r.method == m and r.detected]
        sug = suggest_cutoffs(base(m), off, {sid: p.name for sid, p in printings.items()})
        lines.append(f"Cutoffs ({m})")
        if "no_match_distance" in sug:
            lines.append(f"  right top-1 distance: 99th percentile {sug['p99_in']}, max {sug['max_in']}; "
                         f"other-set best distance: 1st percentile {sug['p1_off']}, min {sug['min_off']}")
            lines.append(f"  suggested no_match_distance = {sug['no_match_distance']} "
                         f"(rejects {sug['in_set_rejected']:.1%} of right matches, "
                         f"accepts {sug['off_set_accepted']:.1%} of other-set cards)")
        if "ambiguous_gap" in sug:
            lines.append(f"  suggested ambiguous_gap = {sug['ambiguous_gap']} (from {sug['wrong_count']} wrong-name "
                         f"top matches: flags {sug['wrong_flagged']:.0%} of them and {sug['right_flagged']:.1%} "
                         f"of right ones)")
        else:
            lines.append("  ambiguous_gap: no wrong-name top matches to measure it from")
        if "right_gap_p1" in sug:
            lines.append(f"  gap from a right match to the nearest other name: 1st percentile {sug['right_gap_p1']}")
        lines.append("")

    conf = Counter((r.scryfall_id, r.best_id) for r in base(DEFAULT_METHOD)
                   if r.rank not in (None, 1) and r.detected)
    if conf:
        lines.append(f"Worst confusions ({DEFAULT_METHOD}, green, mild + moderate)")
        for (t, b), n in conf.most_common(15):
            pt, pb = printings[t], printings.get(b)
            lines.append(f"  {n:>3} x  #{pt.number} {pt.name} ({pt.group}) -> "
                         f"#{pb.number if pb else '?'} {pb.name if pb else b} ({pb.group if pb else '?'})")
        lines.append("")
    undetected = [r for r in base(DEFAULT_METHOD) if not r.detected]
    if undetected:
        lines.append(f"Card not found: {len(undetected)} green mild/moderate frames")
    errs = [r.corner_error for r in in_set if r.corner_error is not None and r.mat == "green"]
    if errs:
        lines.append(f"Corner error (green): median {np.median(errs):.1f} px, 99th percentile "
                     f"{np.percentile(errs, 99):.1f} px")
    for m in methods:
        rs = [r for r in results if r.method == m and r.detected]
        if rs:
            lines.append(f"Time per frame on this computer ({m}, one core): detect + warp "
                         f"{np.median([r.detect_ms for r in rs]):.0f} ms, hash "
                         f"{np.median([r.hash_ms for r in rs]):.1f} ms, rank "
                         f"{np.median([r.rank_ms for r in rs]):.1f} ms (medians; not the Pi 4 figure)")
    return "\n".join(lines) + "\n", passed


# ---- Main ----------------------------------------------------------------------------------

def _load(set_code: str, offset: int) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """The set's printings and a fixed sample of printings from other sets."""
    from scanner.hashes import TOKEN_LAYOUTS, set_printings
    from station import db
    cards = set_printings(set_code)
    with db.get_db_cursor(commit=False) as cur:
        cur.execute(
            """SELECT scryfall_id, name, collector_number, raw FROM scryfall_cards
               WHERE set_code <> %s AND layout = 'normal' AND layout <> ALL(%s)
                 AND raw->>'image_status' = 'highres_scan' AND raw->>'lang' = 'en'
               ORDER BY md5(scryfall_id) LIMIT %s;""",
            (set_code.upper(), list(TOKEN_LAYOUTS), offset))
        others = [dict(r) for r in cur.fetchall()]
    return cards, others


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description="Matching evaluation on synthetic frames.")
    parser.add_argument("set_code")
    parser.add_argument("--frames", type=int, default=3, help="Frames per printing per level and mat")
    parser.add_argument("--quick", action="store_true", help="1 frame per printing, moderate, green only")
    parser.add_argument("--mat", dest="mats", action="append", choices=sorted(synth.MATS),
                        help="Mat (repeatable; default: green, grey, black)")
    parser.add_argument("--level", dest="levels", action="append", choices=list(synth.LEVELS),
                        help="Level (repeatable; default: all)")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    parser.add_argument("--save-frames", type=int, default=0, metavar="N",
                        help="Also save the first N frames as JPEGs, for viewing")
    args = parser.parse_args(argv)
    if args.quick:
        args.frames, args.mats, args.levels = 1, ["green"], ["moderate"]
    args.mats = args.mats or ["green", "grey", "black"]
    args.levels = args.levels or list(synth.LEVELS)
    set_code = args.set_code.upper()

    from scanner.hashes import load_set_index
    indexes = {}
    for m in phash.METHODS:
        idx = load_set_index(set_code, m)
        if len(idx):
            indexes[m] = (idx.ids, [bytes(row) for row in idx._bits], idx.names)
    if DEFAULT_METHOD not in indexes:
        print(f"{set_code} has no {DEFAULT_METHOD} hashes: run python -m scanner.hashes prepare {set_code}",
              file=sys.stderr)
        return 2

    cards, others = _load(set_code, OFFSET_SAMPLE)
    raws = {c["scryfall_id"]: c["raw"] for c in cards + others}
    printings = {c["scryfall_id"]: Printing(c["scryfall_id"], c["name"], c["collector_number"],
                                            group_of(c["raw"])) for c in cards}
    twin_groups = mark_twins(list(printings.values()), raws)

    print(f"Fetching {len(raws)} large images (cached in cache/scryfall/large)", file=sys.stderr)
    paths: Dict[str, str] = {}
    for n, (sid, raw) in enumerate(raws.items(), 1):
        try:
            images.card_image(sid, raw, "large")
            paths[sid] = images.cache_path(sid, images.image_url(raw, "large"), "large")
        except images.ImageError as e:
            print(f"\n  skipped {raw.get('name')}: {e}", file=sys.stderr)
        print(f"\r  {n}/{len(raws)}", end="", file=sys.stderr)
    print(file=sys.stderr)

    out_dir = mode.data_dir("scanner")
    os.makedirs(out_dir, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    frames_dir = os.path.join(out_dir, f"frames_{set_code}_{stamp}")
    if args.save_frames:
        os.makedirs(frames_dir, exist_ok=True)
    tasks = []
    for sid in printings:
        if sid not in paths:
            continue
        for mat in args.mats:
            for lv in args.levels:
                for k in range(args.frames):
                    tasks.append((sid, mat, lv, k, True, synth.frame_seed(args.seed, sid, mat, lv, k), ""))
    for sid in (c["scryfall_id"] for c in others):
        if sid in paths:
            tasks.append((sid, "green", "moderate", 0, False, synth.frame_seed(args.seed, sid, "off"), ""))
    for i in range(min(args.save_frames, len(tasks))):
        t = tasks[i * max(1, len(tasks) // args.save_frames)]
        tasks[i * max(1, len(tasks) // args.save_frames)] = t[:6] + (
            os.path.join(frames_dir, f"{t[1]}_{t[2]}_{t[0]}_{t[3]}.jpg"),)

    print(f"Matching {len(tasks)} frames on {args.workers} workers", file=sys.stderr)
    start = time.monotonic()
    results: List[FrameResult] = []
    with ProcessPoolExecutor(args.workers, initializer=_init_worker, initargs=(indexes, paths)) as pool:
        for n, rows in enumerate(pool.map(run_frame, tasks, chunksize=16), 1):
            results.extend(rows)
            if n % 50 == 0 or n == len(tasks):
                print(f"\r  {n}/{len(tasks)}", end="", file=sys.stderr)
    print(file=sys.stderr)
    elapsed = time.monotonic() - start

    text, passed = report(set_code, printings, twin_groups, results, elapsed, args)
    base_path = os.path.join(out_dir, f"eval_{set_code}_{stamp}")
    with open(base_path + ".txt", "w", encoding="utf-8") as f:
        f.write(text)
    with open(base_path + ".csv", "w", newline="", encoding="utf-8") as f:
        fields = list(asdict(results[0]).keys()) + ["name", "number", "group", "twin"] if results else []
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in results:
            p = printings.get(r.scryfall_id)
            w.writerow({**asdict(r), "name": p.name if p else raws[r.scryfall_id]["name"],
                        "number": p.number if p else "", "group": p.group if p else "other set",
                        "twin": p.twin if p else ""})
    print(text)
    print(f"Report: {base_path}.txt (+ .csv)")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
