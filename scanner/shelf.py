"""Shelf-order check of a scanning session (Sections 3a and 5).

A section is sorted by name (case- and accent-insensitive), then collector number, then finish
(`FO` before `NF`: a printing's foil copies sit just before its non-foil copies). The scanned
stack should already be in that order. The check keeps the longest run of cards that is already
in order and flags only the cards outside it, each with where it goes, so the fewest cards move.
Copies of one printing and finish have the same key, so they count as one run wherever they were
scanned; a copy scanned away from its others is flagged to go back next to them.
"""

from bisect import bisect_right
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from station.import_live_inventory import collector_number_sort_key, name_sort_key

Key = Tuple[Any, ...]


def shelf_key(name: str, number: str, finish: str) -> Key:
    """Where a card sorts in a section."""
    return (name_sort_key(name), collector_number_sort_key(number), (finish or "NF").upper())


@dataclass
class Item:
    """One confirmed entry, in scanning order."""

    entry_id: int
    key: Key
    label: str        # e.g. "Asari Captain #142 foil"


@dataclass
class Flag:
    entry_id: int
    label: str
    message: str      # "goes between A and B"


def longest_in_order(keys: Sequence[Key]) -> List[int]:
    """Indexes of a longest non-decreasing subsequence of keys (patience sorting)."""
    tails: List[Key] = []        # smallest tail key of a run of each length
    tail_idx: List[int] = []
    prev: List[Optional[int]] = [None] * len(keys)
    for i, k in enumerate(keys):
        j = bisect_right(tails, k)
        if j == len(tails):
            tails.append(k)
            tail_idx.append(i)
        else:
            tails[j] = k
            tail_idx[j] = i
        prev[i] = tail_idx[j - 1] if j > 0 else None
    out: List[int] = []
    i = tail_idx[-1] if tail_idx else None
    while i is not None:
        out.append(i)
        i = prev[i]
    return out[::-1]


def check(items: Sequence[Item]) -> List[Flag]:
    """The cards to move, with where each goes.

    Args:
        items (Sequence[Item]): Confirmed entries in scanning order (set-asides left out).

    Returns:
        List[Flag]: One flag per card outside the longest in-order run, in scanning order.
    """
    keep = set(longest_in_order([it.key for it in items]))
    kept = [items[i] for i in sorted(keep)]
    flags: List[Flag] = []
    for i, it in enumerate(items):
        if i in keep:
            continue
        same = next((k for k in kept if k.key == it.key), None)
        if same:
            msg = f"goes with the other copies of {same.label}"
        else:
            before = [k for k in kept if k.key < it.key]
            after = [k for k in kept if k.key > it.key]
            if before and after:
                msg = f"goes between {before[-1].label} and {after[0].label}"
            elif after:
                msg = f"goes first, before {after[0].label}"
            elif before:
                msg = f"goes last, after {before[-1].label}"
            else:
                msg = "out of order"
        flags.append(Flag(it.entry_id, it.label, msg))
    return flags


def confirm_warning(previous: Optional[Item], current: Item) -> Optional[str]:
    """The scanning screen's warning when a card sorts before the card confirmed just before it."""
    if previous is None or current.key >= previous.key:
        return None
    if current.key[:2] == previous.key[:2]:
        return f"out of order: the foil goes before the non-foil {previous.label}"
    return f"out of order: belongs before {previous.label}"


def describe(entry: Dict[str, Any]) -> str:
    """An entry's label for messages."""
    foil = " foil" if entry.get("finish") == "FO" else ""
    return f"{entry.get('name', '?')} #{entry.get('number', '?')}{foil}"
