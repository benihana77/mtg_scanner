"""A scanning session (Section 5, M2): one set, both finishes, one section when listed.

The session holds the set's catalog (non-foil and foil rows priced like an intake sheet), the
card currently on screen (pending until it is confirmed, set aside or discarded), the typed
quantity, and the confirmed and set-aside entries in scanning order. It is one JSON file in
`mode.data_dir("sessions")`, rewritten safely after every change, so a crash or restart loses
nothing. Only one session is open at a time.

The Session class is pure state and rules; the station (scanner/station.py) feeds it matches and
key actions, logs what it returns and saves it.
"""

import datetime
import json
import os
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

from scanner import shelf

FINISHES = ("NF", "FO")
STALE_AFTER = datetime.timedelta(hours=24)
MAX_QUANTITY = 99
SESSION_RE = re.compile(r"^session_([A-Z0-9]+)_(\d{8}-\d{6})\.json$")

OPEN = "open"
REVIEWED = "reviewed"
CLOSED = "closed"

CONFIRM = "confirm"
ASIDE = "aside"

# Set-aside reasons.
NO_MATCH = "no_match"
NOT_SOLD = "not_sold"
OPERATOR = "operator"


class SessionError(Exception):
    """A session cannot be started or changed (the message is for the screen)."""


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _iso(t: datetime.datetime) -> str:
    return t.isoformat(timespec="seconds")


def row_key(scryfall_id: str, finish: str) -> str:
    return f"{scryfall_id}|{finish}"


# --------------------------------------------------------------------------- catalog


def catalog_from_rows(products: Sequence[Dict[str, Any]], rows_by_finish: Dict[str, List[Dict[str, str]]]
                      ) -> Dict[str, Dict[str, str]]:
    """Maps intake-sheet rows (keyed by product) to printings: {"<scryfall_id>|<finish>": row}.

    Args:
        products: ManaPool products (fetch_single_products), which carry the Scryfall IDs.
        rows_by_finish: intake_sheet.build_rows rows for "NF" and "FO".
    """
    by_pid = {r["product_id"]: r for rows in rows_by_finish.values() for r in rows}
    catalog: Dict[str, Dict[str, str]] = {}
    for p in products:
        sids = p.get("scryfall_ids") or [p.get("scryfall_id")]
        for v in p.get("variants", []):
            row = by_pid.get(v.get("product_id"))
            if not row:
                continue
            for sid in sids:
                if sid:
                    catalog[row_key(sid, row["finish"])] = dict(row)
    return catalog


def build_catalog(set_code: str) -> Dict[str, Any]:
    """Reads the set's printings and prices (the mirror, ManaPool's catalog and price feed, the
    repricer rule), as `intake_sheet new` does for both finishes.

    Returns:
        Dict[str, Any]: 'printings' {scryfall_id: name, number, image, layout}, 'catalog',
        'feed_as_of'.

    Raises:
        SessionError: The set is not in the mirror, is tokens only, or has no products.
    """
    from scanner import hashes, images
    from station import intake_sheet, manapool_client, repricer, scryfall_mirror

    set_code = set_code.strip().upper()
    cards = scryfall_mirror.cards_in_set(set_code)
    if not cards:
        raise SessionError(f"{set_code} isn't in the Scryfall mirror. Refresh the mirror first "
                           "(TUI [8], or python -m station.scryfall_mirror refresh).")
    if all(scryfall_mirror.is_token_layout(c["layout"]) for c in cards):
        raise SessionError(f"{set_code} contains only tokens; tokens are handled separately.")
    config = repricer.load_config()
    as_of, products = manapool_client.fetch_single_products(
        scryfall_ids=[c["scryfall_id"] for c in cards if not scryfall_mirror.is_token_layout(c["layout"])])
    product_ids = [v["product_id"] for p in products for v in p.get("variants", [])]
    listed, pins = intake_sheet.load_listed(product_ids), repricer.load_pins()
    rows = {f: intake_sheet.build_rows(set_code, cards, products, f == "FO", config, listed, pins)["rows"]
            for f in FINISHES}
    if not any(rows.values()):
        raise SessionError(f"ManaPool has no NM products for {set_code}.")
    printings = {}
    for c in hashes.set_printings(set_code):
        try:
            image = images.image_url(c["raw"], "normal")
        except Exception:
            image = ""
        printings[c["scryfall_id"]] = {"name": c["name"], "number": c["collector_number"], "image": image}
    return {"printings": printings, "catalog": catalog_from_rows(products, rows), "feed_as_of": as_of}


# --------------------------------------------------------------------------- session


class Session:
    """One scanning session's state and rules."""

    def __init__(self, data: Dict[str, Any], path: Optional[str] = None) -> None:
        self.data = data
        self.path = path

    # ---- creation and files

    @classmethod
    def create(cls, set_code: str, printings: Dict[str, Dict[str, str]], catalog: Dict[str, Dict[str, str]],
               folder: Optional[str], feed_as_of: Any = None, now: Optional[datetime.datetime] = None) -> "Session":
        """A new open session (saved at once when folder is given)."""
        now = now or _now()
        set_code = set_code.strip().upper()
        sid = f"{set_code}_{now.astimezone().strftime('%Y%m%d-%H%M%S')}"
        data = {
            "version": 1, "id": sid, "set_code": set_code, "state": OPEN,
            "opened_at": _iso(now), "priced_at": _iso(now), "feed_as_of": feed_as_of,
            "printings": printings, "catalog": catalog, "edited_prices": [],
            "entries": [], "next_id": 1, "pending": None, "typed": "", "sheet": None,
        }
        path = os.path.join(folder, f"session_{sid}.json") if folder else None
        s = cls(data, path)
        s.save()
        return s

    @classmethod
    def load(cls, path: str) -> "Session":
        with open(path, encoding="utf-8") as f:
            return cls(json.load(f), path)

    def save(self) -> None:
        """Rewrites the session file atomically (temporary file + rename)."""
        if not self.path:
            return
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.data, f, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)

    # ---- basic reads

    @property
    def id(self) -> str:
        return self.data["id"]

    @property
    def set_code(self) -> str:
        return self.data["set_code"]

    @property
    def state(self) -> str:
        return self.data["state"]

    @property
    def entries(self) -> List[Dict[str, Any]]:
        return self.data["entries"]

    @property
    def pending(self) -> Optional[Dict[str, Any]]:
        return self.data["pending"]

    def printing(self, scryfall_id: Optional[str]) -> Dict[str, str]:
        return self.data["printings"].get(scryfall_id or "", {"name": "?", "number": "?", "image": ""})

    def row(self, scryfall_id: Optional[str], finish: str) -> Optional[Dict[str, str]]:
        return self.data["catalog"].get(row_key(scryfall_id or "", finish))

    def price_cents(self, scryfall_id: Optional[str], finish: str) -> Optional[int]:
        from station.intake_sheet import price_cents
        row = self.row(scryfall_id, finish)
        return price_cents(row["price"]) if row else None

    def quantity(self) -> int:
        """The typed quantity (nothing typed means 1)."""
        return int(self.data["typed"]) if self.data["typed"] else 1

    def card_view(self, scryfall_id: Optional[str], finish: str) -> Dict[str, Any]:
        """What the screen shows for one printing in one finish."""
        p = self.printing(scryfall_id)
        return {"scryfall_id": scryfall_id, "name": p["name"], "number": p["number"], "image": p.get("image", ""),
                "finish": finish, "price_cents": self.price_cents(scryfall_id, finish),
                "sold": self.row(scryfall_id, finish) is not None}

    def _modifiable(self) -> None:
        if self.state == CLOSED:
            raise SessionError("This session is closed.")

    # ---- the pending card

    def set_pending(self, status: str, candidates: Sequence[Tuple[str, int]], gap: Optional[int] = None,
                    frame: Any = None) -> bool:
        """Puts a new match on screen. Refused (False) while another card is pending.

        Args:
            status (str): scanner.match status.
            candidates: (scryfall_id, distance), best first.
            gap: Name gap of the best match.
            frame: Frame number the match came from.
        """
        self._modifiable()
        if self.pending is not None:
            return False
        self.data["pending"] = {"status": status, "gap": gap, "frame": frame, "highlight": 0,
                                "stepped": False, "foil": False,
                                "candidates": [{"scryfall_id": s, "distance": int(d)} for s, d in candidates]}
        self.data["typed"] = ""
        return True

    def highlighted(self) -> Optional[Dict[str, Any]]:
        p = self.pending
        if not p or not p["candidates"]:
            return None
        return p["candidates"][p["highlight"]]

    def finish(self) -> str:
        return "FO" if self.pending and self.pending["foil"] else "NF"

    # ---- key actions; each returns {"ok", "message", "entry", "event"}

    @staticmethod
    def _result(ok: bool = True, message: Optional[str] = None, entry: Optional[Dict[str, Any]] = None,
                event: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        return {"ok": ok, "message": message, "entry": entry, "event": event}

    def digit(self, d: str) -> Dict[str, Any]:
        typed = (self.data["typed"] + d).lstrip("0")
        if typed and int(typed) > MAX_QUANTITY:
            return self._result(False, f"Quantity is at most {MAX_QUANTITY}.")
        self.data["typed"] = typed
        return self._result()

    def backspace(self) -> Dict[str, Any]:
        self.data["typed"] = self.data["typed"][:-1]
        return self._result()

    def clear(self) -> Dict[str, Any]:
        self.data["typed"] = ""
        return self._result()

    def next_candidate(self) -> Dict[str, Any]:
        p = self.pending
        if not p or not p["candidates"]:
            return self._result(False, "No card to step through.")
        p["highlight"] = (p["highlight"] + 1) % len(p["candidates"])
        p["stepped"] = True
        return self._result()

    def toggle_foil(self) -> Dict[str, Any]:
        if not self.pending:
            return self._result(False, "No card on screen.")
        self.pending["foil"] = not self.pending["foil"]
        return self._result()

    def _add_entry(self, kind: str, scryfall_id: Optional[str], finish: str, reason: Optional[str],
                   search: bool) -> Dict[str, Any]:
        p = self.pending or {}
        cand = None
        if scryfall_id and p.get("candidates"):
            cand = next(((i, c) for i, c in enumerate(p["candidates"]) if c["scryfall_id"] == scryfall_id), None)
        pr = self.printing(scryfall_id)
        entry = {
            "id": self.data["next_id"], "kind": kind, "scryfall_id": scryfall_id, "finish": finish,
            "name": pr["name"] if scryfall_id else None, "number": pr["number"] if scryfall_id else None,
            "quantity": self.quantity(), "reason": reason, "search": search,
            "rank": cand[0] + 1 if cand else None, "distance": cand[1]["distance"] if cand else None,
            "status": p.get("status"), "gap": p.get("gap"), "frame": p.get("frame"),
            "at": _iso(_now()), "warning": None,
        }
        if kind == CONFIRM:
            prev = next((e for e in reversed(self.entries) if e["kind"] == CONFIRM), None)
            entry["warning"] = shelf.confirm_warning(self._item(prev) if prev else None, self._item(entry))
        self.data["next_id"] += 1
        self.entries.append(entry)
        self.data["pending"] = None
        self.data["typed"] = ""
        return entry

    def _event(self, action: str, entry: Dict[str, Any]) -> Dict[str, Any]:
        return {"action": action, "session": self.id, "set": self.set_code, **{
            k: entry.get(k) for k in ("id", "kind", "scryfall_id", "name", "number", "finish", "quantity",
                                      "reason", "rank", "distance", "gap", "status", "search", "frame")}}

    def confirm(self) -> Dict[str, Any]:
        """Enter: confirms the highlighted candidate; sets it aside if not sold in this finish."""
        self._modifiable()
        p = self.pending
        if not p:
            return self._result(False, "No card on screen.")
        cand = self.highlighted()
        if cand is None or (p["status"] == "no_match" and not p["stepped"]):
            return self._result(False, "No match in this set: set it aside or search.")
        finish = self.finish()
        if self.row(cand["scryfall_id"], finish) is None:
            return self.aside(NOT_SOLD)
        entry = self._add_entry(CONFIRM, cand["scryfall_id"], finish, None, False)
        return self._result(True, entry["warning"], entry, self._event("confirm", entry))

    def aside(self, reason: Optional[str] = None) -> Dict[str, Any]:
        """+: sets the card aside (counted, never listed), keeping the best guess."""
        self._modifiable()
        p = self.pending
        if not p:
            return self._result(False, "No card on screen.")
        if reason is None:
            reason = NO_MATCH if p["status"] == "no_match" else OPERATOR
        cand = self.highlighted()
        guess = cand["scryfall_id"] if cand and (p["status"] != "no_match" or p["stepped"]) else None
        entry = self._add_entry(ASIDE, guess, self.finish(), reason, False)
        msg = {NOT_SOLD: f"Not sold in {'foil' if entry['finish'] == 'FO' else 'non-foil'}: set aside.",
               NO_MATCH: "Set aside (no match)."}.get(reason, "Set aside.")
        return self._result(True, msg, entry, self._event("aside", entry))

    def pick(self, scryfall_id: str, finish: Optional[str] = None) -> Dict[str, Any]:
        """A search pick: confirms this printing with the typed quantity, logged as picked by search.
        Works with or without a card on screen."""
        self._modifiable()
        if scryfall_id not in self.data["printings"]:
            return self._result(False, "Not a printing of this set.")
        finish = finish or self.finish()
        if self.row(scryfall_id, finish) is None:
            return self._result(False, f"Not sold in {'foil' if finish == 'FO' else 'non-foil'}.")
        entry = self._add_entry(CONFIRM, scryfall_id, finish, None, True)
        return self._result(True, entry["warning"], entry, self._event("confirm", entry))

    def cancel(self) -> Dict[str, Any]:
        """Esc: discards the pending card."""
        if not self.pending:
            return self._result(False)
        self.data["pending"] = None
        self.data["typed"] = ""
        return self._result(True, "Card discarded.")

    def undo(self) -> Dict[str, Any]:
        """-: removes the last entry (again for the one before)."""
        self._modifiable()
        if not self.entries:
            return self._result(False, "Nothing to undo.")
        entry = self.entries.pop()
        what = shelf.describe(entry) if entry["scryfall_id"] else "set-aside card"
        return self._result(True, f"Undone: {entry['quantity']} × {what}.", entry, self._event("undo", entry))

    # ---- review

    def entry(self, entry_id: int) -> Dict[str, Any]:
        for e in self.entries:
            if e["id"] == entry_id:
                return e
        raise SessionError(f"No entry {entry_id}.")

    def edit_entry(self, entry_id: int, scryfall_id: Optional[str] = None, finish: Optional[str] = None,
                   quantity: Optional[int] = None) -> Dict[str, Any]:
        self._modifiable()
        e = self.entry(entry_id)
        sid = scryfall_id or e["scryfall_id"]
        fin = finish or e["finish"]
        if sid not in self.data["printings"]:
            raise SessionError("Not a printing of this set.")
        if e["kind"] == CONFIRM and self.row(sid, fin) is None:
            raise SessionError(f"Not sold in {'foil' if fin == 'FO' else 'non-foil'}.")
        if quantity is not None and not 1 <= int(quantity) <= MAX_QUANTITY:
            raise SessionError(f"Quantity must be 1 to {MAX_QUANTITY}.")
        p = self.printing(sid)
        e.update(scryfall_id=sid, finish=fin, name=p["name"], number=p["number"], edited=True)
        if quantity is not None:
            e["quantity"] = int(quantity)
        if self.state == REVIEWED:
            self.data["state"] = OPEN
        return e

    def remove_entry(self, entry_id: int) -> Dict[str, Any]:
        self._modifiable()
        e = self.entry(entry_id)
        self.entries.remove(e)
        if self.state == REVIEWED:
            self.data["state"] = OPEN
        return e

    def set_price(self, scryfall_id: str, finish: str, cents: int) -> None:
        """A hand-edited listing price (kept when prices are refreshed)."""
        self._modifiable()
        row = self.row(scryfall_id, finish)
        if row is None:
            raise SessionError("Not sold in this finish.")
        if cents < 0:
            raise SessionError("Price cannot be negative.")
        row["price"] = f"{cents / 100:.2f}"
        key = row_key(scryfall_id, finish)
        if key not in self.data["edited_prices"]:
            self.data["edited_prices"].append(key)

    def is_stale(self, now: Optional[datetime.datetime] = None) -> bool:
        priced = datetime.datetime.fromisoformat(self.data["priced_at"])
        return (now or _now()) - priced > STALE_AFTER

    def refresh_prices(self, catalog: Dict[str, Dict[str, str]], feed_as_of: Any = None,
                       now: Optional[datetime.datetime] = None) -> int:
        """Takes new prices for every row not edited by hand; returns how many changed."""
        changed = 0
        edited = set(self.data["edited_prices"])
        for key, row in catalog.items():
            old = self.data["catalog"].get(key)
            if old is None:
                self.data["catalog"][key] = dict(row)
            elif key not in edited and old.get("price") != row.get("price"):
                old.update({k: row[k] for k in ("price", "market_low", "market_price", "market_price_foil") if k in row})
                changed += 1
        self.data["priced_at"] = _iso(now or _now())
        self.data["feed_as_of"] = feed_as_of
        return changed

    # ---- totals and shelf order

    def confirmed(self) -> List[Dict[str, Any]]:
        return [e for e in self.entries if e["kind"] == CONFIRM]

    def totals(self) -> Dict[str, int]:
        conf = self.confirmed()
        value = sum((self.price_cents(e["scryfall_id"], e["finish"]) or 0) * e["quantity"] for e in conf)
        return {"copies": sum(e["quantity"] for e in conf),
                "distinct": len({(e["scryfall_id"], e["finish"]) for e in conf}),
                "value_cents": value,
                "aside": sum(e["quantity"] for e in self.entries if e["kind"] == ASIDE)}

    def _item(self, e: Dict[str, Any]) -> shelf.Item:
        return shelf.Item(e["id"], shelf.shelf_key(e["name"], e["number"], e["finish"]), shelf.describe(e))

    def shelf_flags(self) -> List[shelf.Flag]:
        return shelf.check([self._item(e) for e in self.confirmed()])

    # ---- finishing

    def sheet_rows(self) -> List[Dict[str, str]]:
        """The confirmed cards as intake-sheet rows (one per product, quantities summed), in shelf order."""
        from station.import_live_inventory import _set_sort_key
        qty: Dict[str, int] = {}
        for e in self.confirmed():
            key = row_key(e["scryfall_id"], e["finish"])
            qty[key] = qty.get(key, 0) + e["quantity"]
        rows = []
        for key, q in qty.items():
            row = dict(self.data["catalog"][key])
            row["quantity"] = str(q)
            rows.append(row)
        return sorted(rows, key=_set_sort_key)

    def mark_reviewed(self) -> None:
        self._modifiable()
        if self.pending:
            raise SessionError("Deal with the card on screen first.")
        if not self.confirmed():
            raise SessionError("No confirmed cards to review.")
        self.data["state"] = REVIEWED

    def finish_session(self, intake_dir: str, today: Optional[datetime.date] = None) -> str:
        """Writes the intake sheet (confirmed quantities filled in) and closes the session.

        Returns:
            str: The sheet's path.
        """
        from station import intake_sheet
        if self.state != REVIEWED:
            raise SessionError("Review the session before finishing it.")
        today = today or datetime.date.today()
        stem = f"intake_{self.set_code}_station_{today.isoformat()}"
        path = os.path.join(intake_dir, f"{stem}.csv")
        n = 2
        while os.path.exists(path):
            path = os.path.join(intake_dir, f"{stem}-{n}.csv")
            n += 1
        os.makedirs(intake_dir, exist_ok=True)
        intake_sheet.write_sheet(path, self.sheet_rows())
        self.data["sheet"] = path
        self.data["state"] = CLOSED
        self.data["closed_at"] = _iso(_now())
        return path

    def close_unlisted(self) -> None:
        """Closes the session without a sheet (the file is kept)."""
        self.data["state"] = CLOSED
        self.data["closed_at"] = _iso(_now())


def open_session(folder: str) -> Optional[Session]:
    """The open (or reviewed, not finished) session in a folder, newest first, if any."""
    if not os.path.isdir(folder):
        return None
    for name in sorted(os.listdir(folder), reverse=True):
        if SESSION_RE.match(name):
            try:
                s = Session.load(os.path.join(folder, name))
            except (OSError, ValueError):
                continue
            if s.state != CLOSED:
                return s
    return None


def recent_sets(folder: str, limit: int = 6) -> List[str]:
    """Set codes of the latest sessions, newest first."""
    if not os.path.isdir(folder):
        return []
    out: List[str] = []
    for name in sorted(os.listdir(folder), key=lambda n: (SESSION_RE.match(n) or [None, "", ""])[2], reverse=True):
        m = SESSION_RE.match(name)
        if m and m.group(1) not in out:
            out.append(m.group(1))
    return out[:limit]
