"""Fake-camera decks for the station (Section 5, M2): frame folders that imitate scanning a stack.

Each card goes through: empty mat, the card sliding in (touching the frame edge, then moving),
sometimes a hand still over it, the card lying still, the card lifted off. The deck mixes in
identical copies one after another, stacks placed as one card (typed quantity above 1), cards
marked foil, a card from another set, a token, and one card out of shelf order.

    python -m scanner.fakedeck NEO --cards 40            # dev/decks/NEO-40/
    python -m scanner.station --camera files:dev/decks/NEO-40

deck.json records what every frame shows and, per card, what the operator should do, so the
station's end-to-end test can play the deck and press the right keys.
"""

import argparse
import json
import os
import random
import sys
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence

import cv2
import numpy as np

from scanner import camera, synth

JPEG_QUALITY = 88
SKIN_BGR = (120, 150, 200)


@dataclass
class DeckCard:
    """One placement on the mat."""

    image: np.ndarray                      # card image (BGR, portrait)
    label: Dict[str, Any] = field(default_factory=dict)   # kind, scryfall_id, name, number...
    quantity: int = 1                      # quantity the operator types (a stack placed as one)
    foil: bool = False                     # the operator presses the foil key
    hand: bool = False                     # a hand stays over the card for a moment


def _jpeg(path: str, img: np.ndarray) -> None:
    cv2.imwrite(path, img, [cv2.IMWRITE_JPEG_QUALITY, JPEG_QUALITY])


def empty_frame(seed: int, mat: str = "green", size=synth.FRAME_SIZE) -> np.ndarray:
    """The empty mat, with sensor noise."""
    rng = np.random.default_rng(seed)
    frame = synth.make_mat(rng, synth.MATS[mat], size)
    frame += rng.normal(0, 3.0, frame.shape).astype(np.float32)
    return np.clip(frame, 0, 255).astype(np.uint8)


def add_hand(frame: np.ndarray, corners: np.ndarray, seed: int) -> np.ndarray:
    """A hand reaching in from the bottom edge to the card's lower half."""
    rng = np.random.default_rng(seed)
    out = frame.copy()
    h, w = out.shape[:2]
    tip_x = float(corners[:, 0].mean() + rng.uniform(-0.2, 0.2) * (corners[1, 0] - corners[0, 0]))
    tip_y = float(corners[2:, 1].mean() - rng.uniform(0.1, 0.3) * (corners[3, 1] - corners[0, 1]))
    width = int(w * 0.07)
    cv2.rectangle(out, (int(tip_x - width), int(tip_y)), (int(tip_x + width), h), SKIN_BGR, -1)
    cv2.ellipse(out, (int(tip_x), int(tip_y)), (width, int(width * 0.8)), 0, 0, 360, SKIN_BGR, -1)
    return out


def build_deck(folder: str, cards: Sequence[DeckCard], seed: int = 1, level: str = "mild",
               mat: str = "green", fps: float = 10.0, size=synth.FRAME_SIZE,
               progress: Optional[Callable[[int, int], None]] = None) -> Dict[str, Any]:
    """Writes a deck folder: frames/ and deck.json.

    Args:
        folder (str): Output folder (created; existing frames are overwritten).
        cards (Sequence[DeckCard]): Placements, in scanning order.
        seed (int): Deck seed.
        level (str): Distortion level (synth.LEVELS).
        mat (str): Mat colour (synth.MATS).
        fps (float): Frame rate the deck is played at.
        size: Frame (width, height).
        progress: Called with (done, total) after each card.

    Returns:
        Dict[str, Any]: The deck.json contents.
    """
    frames_dir = os.path.join(folder, "frames")
    os.makedirs(frames_dir, exist_ok=True)
    w, h = size
    frames: List[Dict[str, Any]] = []
    images = 0

    def save(img: np.ndarray) -> str:
        nonlocal images
        images += 1
        name = f"frames/{images:05d}.jpg"
        _jpeg(os.path.join(folder, name), img)
        return name

    def add(name: str, phase: str, card: Optional[int], times: int = 1) -> None:
        frames.extend({"image": name, "phase": phase, "card": card} for _ in range(times))

    empties = [save(empty_frame(synth.frame_seed("empty", seed, i), mat, size)) for i in range(2)]
    deck_cards = []
    for i, dc in enumerate(cards):
        fseed = synth.frame_seed("deck", seed, i)
        for k in range(3):
            add(empties[k % 2], "empty", None)
        # Sliding in from below: first touching the edge, then clear of it but still moving.
        add(save(synth.make_frame(dc.image, level, fseed, mat, size, shift=(0, h * 0.55))[0]), "moving", i)
        add(save(synth.make_frame(dc.image, level, fseed, mat, size, shift=(w * 0.02, h * 0.06))[0]), "moving", i)
        still = [synth.make_frame(dc.image, level, fseed, mat, size, noise_seed=fseed + n) for n in range(2)]
        corners = still[0][1]
        if dc.hand:
            add(save(add_hand(still[0][0], corners, fseed)), "hand", i, 2)
        names = [save(f) for f, _ in still]
        for k in range(6):
            add(names[k % 2], "still", i)
        add(save(synth.make_frame(dc.image, level, fseed, mat, size, shift=(0, h * 0.08))[0]), "moving", i)
        add(save(synth.make_frame(dc.image, level, fseed, mat, size, shift=(0, h * 0.6))[0]), "moving", i)
        deck_cards.append(dict(dc.label, index=i, quantity=dc.quantity, foil=dc.foil, hand=dc.hand,
                               corners=[[round(float(x), 1) for x in p] for p in corners]))
        if progress:
            progress(i + 1, len(cards))
    for k in range(4):
        add(empties[k % 2], "empty", None)
    deck = {"fps": fps, "seed": seed, "level": level, "mat": mat, "frames": frames, "cards": deck_cards}
    with open(os.path.join(folder, camera.DECK_FILE), "w", encoding="utf-8") as f:
        json.dump(deck, f, indent=1)
    return deck


# --------------------------------------------------------------------------- choosing real cards


def _shelf_key(c: Dict[str, Any]):
    from station.import_live_inventory import collector_number_sort_key, name_sort_key
    return (name_sort_key(c["name"]), collector_number_sort_key(c["collector_number"]))


def choose_cards(set_code: str, count: int, seed: int) -> List[Dict[str, Any]]:
    """Picks a deck's placements from the database: set printings in shelf order, plus the
    planted cases (copies, stacks, foils, a hand, one out of order, another set's card, a token).

    Returns:
        List[Dict[str, Any]]: Placement plans: raw card row, kind, quantity, foil, hand.
    """
    from scanner import hashes
    from station import db

    rnd = random.Random(seed)
    printings = hashes.set_printings(set_code)
    if not printings:
        raise ValueError(f"{set_code.upper()} is not in scryfall_cards (refresh the mirror)")
    picked = sorted(rnd.sample(printings, min(count, len(printings))), key=_shelf_key)
    plans = [{"card": c, "kind": "in_set", "quantity": 1, "foil": False, "hand": False} for c in picked]
    n = len(plans)
    if n >= 8:
        # Identical copies one after another, two stacks, foils, a hand, one card out of order.
        for j in (n // 4, (3 * n) // 4):
            plans.insert(j + 1, dict(plans[j]))
        plans[n // 3]["quantity"] = 3
        plans[(2 * n) // 3]["quantity"] = 4
        for j in (2, n // 2, n - 2):
            plans[j]["foil"] = True
        for j in range(4, len(plans), 7):
            plans[j]["hand"] = True
        moved = plans.pop(len(plans) - 3)
        moved["out_of_order"] = True
        plans.insert(1, moved)
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("""SELECT scryfall_id, name, collector_number, set_code, raw FROM scryfall_cards
                       WHERE set_code <> %s AND layout = 'normal'
                       ORDER BY md5(scryfall_id || %s) LIMIT 1;""", (set_code.upper(), str(seed)))
        other = cur.fetchone()
        cur.execute("""SELECT scryfall_id, name, collector_number, set_code, raw FROM scryfall_cards
                       WHERE set_code IN (%s, %s) AND layout = ANY(%s)
                       ORDER BY md5(scryfall_id || %s) LIMIT 1;""",
                    (set_code.upper(), "T" + set_code.upper(), list(hashes.TOKEN_LAYOUTS), str(seed)))
        token = cur.fetchone()
    for row, kind, at in ((other, "off_set", len(plans) // 2 + 1), (token, "token", len(plans) - 1)):
        if row:
            plans.insert(at, {"card": dict(row), "kind": kind, "quantity": 1, "foil": False, "hand": False})
    return plans


def main(argv: Optional[Sequence[str]] = None) -> int:
    from scanner import images
    from station import mode

    ap = argparse.ArgumentParser(description="Build a fake-camera deck for the station.")
    ap.add_argument("set_code")
    ap.add_argument("--cards", type=int, default=40, help="printings of the set (default 40)")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--level", default="mild", choices=sorted(synth.LEVELS))
    ap.add_argument("--mat", default="green", choices=sorted(synth.MATS))
    ap.add_argument("--out", help="output folder (default dev/decks/<SET>-<cards>)")
    args = ap.parse_args(argv)

    set_code = args.set_code.upper()
    out = args.out or os.path.join(mode.data_dir("decks"), f"{set_code}-{args.cards}")
    plans = choose_cards(set_code, args.cards, args.seed)
    cards = []
    for p in plans:
        c = p["card"]
        img = images.card_image(c["scryfall_id"], c["raw"], "large")
        cards.append(DeckCard(img, {"kind": p["kind"], "scryfall_id": c["scryfall_id"], "name": c["name"],
                                    "number": c["collector_number"], "set": c.get("set_code", set_code),
                                    "out_of_order": p.get("out_of_order", False)},
                              p["quantity"], p["foil"], p["hand"]))

    def show(done: int, total: int) -> None:
        sys.stdout.write(f"\r  frames for card {done}/{total}")
        sys.stdout.flush()

    deck = build_deck(out, cards, seed=args.seed, level=args.level, mat=args.mat, progress=show)
    print(f"\n{out}: {len(deck['cards'])} placements, {len(deck['frames'])} frames "
          f"({len(deck['frames']) / deck['fps']:.0f} s at {deck['fps']:.0f} fps)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
