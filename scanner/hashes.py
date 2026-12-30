"""Reference hashes in `card_hashes`: set preparation and loading (Section 4).

A set is prepared once per method: every non-token printing of the set in `scryfall_cards` gets
a hash of its Scryfall `normal` front-face image. A row is recalculated only when its image
version (the image URL's ?timestamp) differs from the stored one, so a second run downloads
nothing. A session loads its set's hashes with one query into a SetIndex.

CLI (from the repository root):
    python -m scanner.hashes prepare NEO [--method phash16-v1 ...] [--force]
    python -m scanner.hashes status NEO
"""

import argparse
import sys
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence

import psycopg2
import requests

from scanner import images, phash
from scanner.match import SetIndex
from station import db

TOKEN_LAYOUTS = ("token", "double_faced_token", "emblem")
REFERENCE_SIZE = "normal"


@dataclass
class PrepareResult:
    """What one set preparation did."""

    printings: int = 0
    hashed: int = 0
    unchanged: int = 0
    failed: Optional[List[str]] = None


def set_printings(set_code: str) -> List[Dict[str, Any]]:
    """The set's printings that the station matches against (tokens excluded).

    Args:
        set_code (str): Set code, any case.

    Returns:
        List[Dict[str, Any]]: scryfall_id, name, collector_number, raw; in collector-number order.
    """
    with db.get_db_cursor(commit=False) as cur:
        cur.execute(
            """SELECT scryfall_id, name, collector_number, raw FROM scryfall_cards
               WHERE set_code = %s AND layout <> ALL(%s)
               ORDER BY NULLIF(regexp_replace(collector_number, '\\D', '', 'g'), '')::int NULLS LAST,
                        collector_number;""",
            (set_code.upper(), list(TOKEN_LAYOUTS)),
        )
        return [dict(r) for r in cur.fetchall()]


def stored_versions(ids: Sequence[str], method: str) -> Dict[str, str]:
    """Image version of each stored hash of the given printings and method."""
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("SELECT scryfall_id, image_version FROM card_hashes "
                    "WHERE method = %s AND scryfall_id = ANY(%s);", (method, list(ids)))
        return {r["scryfall_id"]: r["image_version"] for r in cur.fetchall()}


def save_hashes(rows: Sequence[tuple]) -> None:
    """Upserts (scryfall_id, method, image_version, hash) rows."""
    if not rows:
        return
    with db.get_db_cursor() as cur:
        cur.executemany(
            """INSERT INTO card_hashes (scryfall_id, method, image_version, hash, computed_at)
               VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
               ON CONFLICT (scryfall_id, method) DO UPDATE
               SET image_version = EXCLUDED.image_version, hash = EXCLUDED.hash,
                   computed_at = EXCLUDED.computed_at;""",
            [(sid, m, v, db_bytes(h)) for sid, m, v, h in rows],
        )


def db_bytes(h: bytes) -> Any:
    """A hash as a BYTEA parameter."""
    return psycopg2.Binary(h)


def prepare_set(set_code: str, methods: Sequence[str] = ("phash16-v1",), force: bool = False,
                use_cache: bool = True,
                progress: Optional[Callable[[int, int], None]] = None) -> PrepareResult:
    """Hashes every printing of a set whose hash is missing or made from an older image.

    Args:
        set_code (str): Set code.
        methods (Sequence[str]): Methods to prepare (scanner.phash.METHODS keys).
        force (bool): Recalculate every row.
        use_cache (bool): Keep downloaded images in cache/scryfall (False on the station).
        progress (Optional[Callable[[int, int], None]]): Called with (done, total).

    Returns:
        PrepareResult: Counts and the printings that failed (no image, download error).

    Raises:
        ValueError: If the set has no printings in the mirror, or a method is unknown.
    """
    for m in methods:
        if m not in phash.METHODS:
            raise ValueError(f"unknown method {m}")
    cards = set_printings(set_code)
    if not cards:
        raise ValueError(f"{set_code.upper()} is not in scryfall_cards (refresh the mirror)")
    stored = {m: stored_versions([c["scryfall_id"] for c in cards], m) for m in methods}
    result = PrepareResult(printings=len(cards), failed=[])
    session = requests.Session()
    batch: List[tuple] = []
    for done, card in enumerate(cards, 1):
        sid = card["scryfall_id"]
        try:
            version = images.image_version(images.image_url(card["raw"], REFERENCE_SIZE))
            todo = [m for m in methods if force or stored[m].get(sid) != version]
            if todo:
                img = images.card_image(sid, card["raw"], REFERENCE_SIZE, session, use_cache)
                batch.extend((sid, m, version, phash.hash_card(img, m)) for m in todo)
                result.hashed += 1
            else:
                result.unchanged += 1
        except images.ImageError as e:
            result.failed.append(f"{card['collector_number']} {card['name']}: {e}")
        if len(batch) >= 100:
            save_hashes(batch)
            batch = []
        if progress:
            progress(done, len(cards))
    save_hashes(batch)
    return result


def load_set_index(set_code: str, method: str = "phash16-v1") -> SetIndex:
    """One set's hashes for one method, in one query.

    Args:
        set_code (str): Set code.
        method (str): Method name.

    Returns:
        SetIndex: The set's index (empty if the set is not prepared).
    """
    with db.get_db_cursor(commit=False) as cur:
        cur.execute(
            """SELECT h.scryfall_id, h.hash, sc.name FROM card_hashes h
               JOIN scryfall_cards sc USING (scryfall_id)
               WHERE sc.set_code = %s AND h.method = %s AND sc.layout <> ALL(%s)
               ORDER BY h.scryfall_id;""",
            (set_code.upper(), method, list(TOKEN_LAYOUTS)),
        )
        rows = cur.fetchall()
    return SetIndex(method, [r["scryfall_id"] for r in rows], [bytes(r["hash"]) for r in rows],
                    {r["scryfall_id"]: r["name"] for r in rows})


def status(set_code: str) -> Dict[str, int]:
    """Stored hashes per method for a set's printings."""
    with db.get_db_cursor(commit=False) as cur:
        cur.execute(
            """SELECT h.method, count(*) AS n FROM card_hashes h
               JOIN scryfall_cards sc USING (scryfall_id)
               WHERE sc.set_code = %s GROUP BY h.method ORDER BY h.method;""",
            (set_code.upper(),))
        return {r["method"]: r["n"] for r in cur.fetchall()}


def _print_progress(done: int, total: int) -> None:
    width = 40
    filled = width * done // total
    print(f"\r  [{'#' * filled}{'.' * (width - filled)}] {done}/{total}", end="", file=sys.stderr)
    if done == total:
        print(file=sys.stderr)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description="Scanner reference hashes (card_hashes).")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare", help="Hash a set's printings (only missing or changed rows)")
    p.add_argument("set_code")
    p.add_argument("--method", action="append", choices=sorted(phash.METHODS),
                   help="Method to prepare (repeatable; default: both)")
    p.add_argument("--force", action="store_true", help="Recalculate every row")
    s = sub.add_parser("status", help="Stored hashes per method")
    s.add_argument("set_code")
    args = parser.parse_args(argv)

    if args.cmd == "status":
        counts = status(args.set_code)
        total = len(set_printings(args.set_code))
        print(f"{args.set_code.upper()}: {total} printings")
        for m in sorted(phash.METHODS):
            print(f"  {m}: {counts.get(m, 0)} hashes")
        return 0

    methods = args.method or sorted(phash.METHODS)
    print(f"Preparing {args.set_code.upper()} ({', '.join(methods)})", file=sys.stderr)
    result = prepare_set(args.set_code, methods, args.force, progress=_print_progress)
    print(f"{result.printings} printings: {result.hashed} hashed, {result.unchanged} unchanged, "
          f"{len(result.failed)} failed")
    for line in result.failed:
        print(f"  failed: {line}")
    return 1 if result.failed else 0


if __name__ == "__main__":
    sys.exit(main())
