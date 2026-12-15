"""Packing slips for ManaPool orders, printed with the pick sheet.

ManaPool's API has no packing slip download, so the slip is drawn here, one page per order,
at the exact positions of ManaPool's own slip (measured 2026-12-14 from a sample it produced:
it lays the page out in whole millimetres). The recipient address must land where ManaPool
puts it, so it shows through the window of a #10 double-window envelope once the sheet is
folded in thirds along the dashed fold line. The store's logo and name replace ManaPool's
logo in the top-left corner (STORE_NAME in .env, config/store_logo.png); the QR code links
to the order's receipt confirmation page.

Buyer data (name, address, totals) is read from ManaPool only when the slips are printed
(`manapool_client.fetch_order_details`), written to a temporary file just long enough for
`lp` to take it, and deleted. Nothing here saves or logs it. Dev mode prints no slips: a dev
run reads live orders, and a dev pick sheet must never lead to a real envelope.

    python -m station.packing_slip                  # print slips for every order waiting to ship
    python -m station.packing_slip --order 869900-3027613
"""

import argparse
import csv
import datetime
import os
import re
import sys
import tempfile
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import segno
from fpdf import FPDF

from station import ROOT
from station import manapool_client
from station import mode
from station import pick_sheet_pdf
from station import printing

# The store's name and logo stay out of the (public) repository: STORE_NAME is set in .env and
# config/store_logo.png is git-ignored, so each machine that prints slips needs both copied in.
# Without them the slip prints with that corner left empty.
STORE_NAME = os.getenv("STORE_NAME", "").strip()
LOGO_PATH = os.path.join(ROOT, "config", "store_logo.png")
SET_MAP_PATH = os.path.join(ROOT, "config", "set_box_map.csv")

# Layout in millimetres from the page's top-left corner, copied from ManaPool's slip.
# Text positions are baselines; "right" and "center" are the edge or centre text aligns to.
LEFT, RIGHT = 10.0, 205.9            # Rules run margin to margin
LOGO_X, LOGO_Y, LOGO_SIZE = 15.0, 15.0, 12.0
STORE_NAME_X, STORE_NAME_BASELINE, STORE_NAME_SIZE = 29.5, 22.8, 14
PURCHASED_X, PURCHASED_BASELINE = 15.0, 35.0
ORDER_RIGHT, ORDER_LABEL_BASELINE, ORDER_DATE_BASELINE = 176.9, 22.0, 30.0
ORDER_KEY_SIZE = 14                  # The pick sheet's order letter, left of the order label
QR_X, QR_Y, QR_SIZE, QR_BORDER = 181.9, 12.0, 22.0, 1
QR_CAPTION, QR_CAPTION_CENTER, QR_CAPTION_BASELINE = "View order on Mana Pool", 192.9, 36.0
HEADER_RULE_Y = 40.0
ADDRESS_X, ADDRESS_BASELINE, ADDRESS_STEP, ADDRESS_SIZE = 35.0, 65.0, 5.0, 11
ADDRESS_MAX_LINES = 4
ADDRESS_MAX_W = 86.0                 # A longer line is set smaller (to stay inside the window)
ADDRESS_MIN_SIZE = 8
FOLD_Y = 279.4 / 3                   # One third of the page: the top fold
FOLD_LABEL, FOLD_LABEL_CENTER, FOLD_LABEL_BASELINE = "Fold", 107.95, 94.13
FOLD_GAP = (102.99, 90.13, 9.925, 6.0)  # White box behind the fold label: x, y, w, h
TABLE_HEAD_BASELINE, TABLE_HEAD_RULE_Y = 105.63, 108.13
FIRST_ROW_BASELINE, ROW_STEP, WRAP_STEP = 114.13, 6.0, 4.2  # A long name wraps to a second line
ROWS_BOTTOM = 240.0                  # Item rows continue on another page below this
CONT_HEAD_BASELINE = 25.0            # Column header on a continuation page
COLUMNS = (  # (heading, alignment, position)
    ("Qty", "center", 19.62), ("Description", "left", 27.24), ("Set", "left", 70.77),
    ("Cond", "center", 130.63), ("Finish", "center", 144.78), ("Lang", "center", 158.93),
    ("#", "center", 175.25), ("Price", "right", 205.9),
)
DESCRIPTION_W, SET_W = 42.0, 52.0    # Room before the next column; longer text wraps
SUMMARY_X = 12.0
GRAY_RULE, GRAY_FOLD = 120, 150
FINISHES = {"NF": "Non-Foil", "FO": "Foil", "EF": "Etched Foil"}

_set_names: Optional[Dict[str, str]] = None


def set_name(code: str) -> str:
    """Full set name from config/set_box_map.csv ('(SOS) Secrets of Strixhaven'), else the code."""
    global _set_names
    if _set_names is None:
        _set_names = {}
        if os.path.isfile(SET_MAP_PATH):
            with open(SET_MAP_PATH, encoding="utf-8-sig") as f:
                for row in csv.DictReader(f):
                    m = re.match(r"\s*\(([A-Za-z0-9]+)\)\s*(.+?)\s*$", row.get("set_label") or "")
                    if m:
                        _set_names[m.group(1).upper()] = m.group(2)
    return _set_names.get((code or "").upper(), (code or "").upper())


def address_lines(address: Dict[str, Any]) -> List[str]:
    """The recipient block as printed: name, street lines, 'City, ST 12345', country if not US.

    At most ADDRESS_MAX_LINES lines: extra street lines are joined onto the first one.
    """
    a = address or {}
    street = [s.strip() for s in (a.get("line1"), a.get("line2"), a.get("line3")) if s and s.strip()]
    city = ", ".join(p for p in ((a.get("city") or "").strip(), " ".join(
        p for p in ((a.get("state") or "").strip(), (a.get("postal_code") or "").strip()) if p)) if p)
    country = (a.get("country") or "").strip()
    tail = [city] + ([country] if country and country.upper() not in ("US", "USA", "UNITED STATES") else [])
    name = [(a.get("name") or "").strip()]
    while street and len(name) + len(street) + len(tail) > ADDRESS_MAX_LINES and len(street) > 1:
        street[0:2] = [f"{street[0]} {street[1]}"]
    return [line for line in name + street + tail if line]


def _money(cents: Any) -> str:
    return f"${(cents or 0) / 100:,.2f}"


def build_slip(order: Dict[str, Any], key: str = "") -> Dict[str, Any]:
    """The contents of one order's packing slip, for `render`.

    Args:
        order (Dict[str, Any]): A ManaPool seller order (`fetch_order_details`).
        key (str): The order's pick sheet letter (A, B, ...), printed by the order label.

    Returns:
        Dict[str, Any]: 'key', 'label', 'date', 'qr_url', 'address' (lines), 'rows' (cells in
            COLUMNS order), 'items', 'subtotal', 'shipping', 'total'.
    """
    created = order.get("created_at") or ""
    try:
        date = datetime.datetime.fromisoformat(created.replace("Z", "+00:00")).astimezone().strftime("%m/%d/%Y")
    except ValueError:
        date = created[:10]
    rows, count, subtotal = [], 0, 0
    for item in order.get("items") or []:
        product = item.get("product") or {}
        card = product.get("single") or product.get("sealed") or {}
        qty = int(item.get("quantity") or 0)
        cents = int(item.get("price_cents") or 0) * qty
        count, subtotal = count + qty, subtotal + cents
        single = product.get("single") is not None
        rows.append([str(qty), card.get("name") or "", set_name(card.get("set") or ""),
                     card.get("condition_id") or "" if single else "",
                     FINISHES.get((card.get("finish_id") or "").upper(), card.get("finish_id") or "") if single else "",
                     card.get("language_id") or "", (card.get("number") or "") if single else "", _money(cents)])
    payment = order.get("payment") or {}
    shipping = payment.get("shipping_cents") or 0
    return {
        "key": key,
        "label": order.get("label") or order.get("id") or "",
        "date": date,
        "qr_url": order.get("receipt_confirmation_url") or None,
        "address": address_lines(order.get("shipping_address") or {}),
        "rows": rows,
        "items": count,
        "subtotal": _money(payment.get("subtotal_cents", subtotal)),
        "shipping": _money(shipping),
        "total": _money(payment.get("total_cents", subtotal + shipping)),
    }


class _SlipPDF(FPDF):
    def __init__(self):
        super().__init__(orientation="P", unit="mm", format="letter")
        self.set_margins(LEFT, LEFT, LEFT)
        self.set_auto_page_break(False)
        fonts = pick_sheet_pdf._font_paths()
        if fonts:
            for style, path in fonts.items():
                self.add_font("DejaVu", style, path)
            self.sheet_font = "DejaVu"
        else:
            self.sheet_font = "helvetica"

    def text_for(self, text: Any) -> str:
        text = str(text)
        if self.sheet_font == "helvetica":
            text = text.encode("latin-1", "replace").decode("latin-1")
        return text

    def put(self, text: Any, x: float, baseline: float, align: str = "left", style: str = "",
            size: float = 10, family: Optional[str] = None, room: Optional[float] = None,
            min_size: float = pick_sheet_pdf.MIN_FONT_SIZE) -> None:
        """Text at a baseline, aligned to x; with `room`, set smaller (then cut) to fit."""
        family = family or self.sheet_font
        text = self.text_for(text)
        self.set_font(family, style, size)
        if room is not None and self.get_string_width(text) > room:
            size = max(min_size, int(size * room / self.get_string_width(text) * 2) / 2)
            self.set_font(family, style, size)
            if self.get_string_width(text) > room:
                while text and self.get_string_width(text + "...") > room:
                    text = text[:-1]
                text = text.rstrip() + "..."
        w = self.get_string_width(text)
        left = x - w if align == "right" else x - w / 2 if align == "center" else x
        self.text(left, baseline, text)

    def rule(self, y: float, gray: int = GRAY_RULE, width: float = 0.2) -> None:
        self.set_draw_color(gray)
        self.set_line_width(width)
        self.line(LEFT, y, RIGHT, y)


def render(slips: Sequence[Dict[str, Any]], path: str) -> None:
    """Writes the slips built by `build_slip` to one PDF, each order starting on a new page."""
    pdf = _SlipPDF()
    pdf.set_title("Packing slips")
    pdf.set_creator("mtg_scanner")
    for slip in slips:
        _draw_slip(pdf, slip)
    pdf.output(path)


def _draw_slip(pdf: _SlipPDF, slip: Dict[str, Any]) -> None:
    pdf.add_page()
    pdf.set_text_color(0)
    if os.path.isfile(LOGO_PATH):
        pdf.image(LOGO_PATH, x=LOGO_X, y=LOGO_Y, w=LOGO_SIZE, h=LOGO_SIZE)
    if STORE_NAME:
        pdf.put(STORE_NAME, STORE_NAME_X, STORE_NAME_BASELINE, style="B", size=STORE_NAME_SIZE)
        pdf.put(f"Purchased from {STORE_NAME}", PURCHASED_X, PURCHASED_BASELINE)

    label = f"Mana Pool Order #{slip['label']}"
    pdf.put(label, ORDER_RIGHT, ORDER_LABEL_BASELINE, align="right")
    if slip["key"]:
        pdf.set_font(pdf.sheet_font, "", 10)
        pdf.put(slip["key"], ORDER_RIGHT - pdf.get_string_width(pdf.text_for(label)) - 3, ORDER_LABEL_BASELINE,
                align="right", style="B", size=ORDER_KEY_SIZE)
    pdf.put(f"Order Date: {slip['date']}", ORDER_RIGHT, ORDER_DATE_BASELINE, align="right")
    if slip["qr_url"]:
        _qr(pdf, slip["qr_url"])
        pdf.put(QR_CAPTION, QR_CAPTION_CENTER, QR_CAPTION_BASELINE, align="center", size=7)
    pdf.rule(HEADER_RULE_Y)

    for n, line in enumerate(slip["address"]):
        pdf.put(line, ADDRESS_X, ADDRESS_BASELINE + n * ADDRESS_STEP, size=ADDRESS_SIZE,
                room=ADDRESS_MAX_W, min_size=ADDRESS_MIN_SIZE)

    pdf.set_dash_pattern(dash=2, gap=2)
    pdf.rule(FOLD_Y, gray=GRAY_FOLD)
    pdf.set_dash_pattern()
    pdf.set_fill_color(255)
    pdf.rect(*FOLD_GAP, style="F")
    pdf.set_text_color(GRAY_FOLD)
    pdf.put(FOLD_LABEL, FOLD_LABEL_CENTER, FOLD_LABEL_BASELINE, align="center", size=8)
    pdf.set_text_color(0)

    _table_head(pdf, TABLE_HEAD_BASELINE, TABLE_HEAD_RULE_Y)
    baseline = last = FIRST_ROW_BASELINE
    for row in slip["rows"]:
        if baseline > ROWS_BOTTOM:
            pdf.add_page()
            pdf.put(f"{slip['key']}  {label} (continued)".strip(), LEFT, 15, size=9)
            _table_head(pdf, CONT_HEAD_BASELINE, CONT_HEAD_BASELINE + 2.5)
            baseline = CONT_HEAD_BASELINE + 8.5
        lines = _item_row(pdf, row, baseline)
        last = baseline + (lines - 1) * WRAP_STEP
        baseline = last + ROW_STEP

    pdf.rule(last + 3, width=0.1)
    pdf.put(f"{slip['items']} item" + ("" if slip["items"] == 1 else "s"), SUMMARY_X, last + 9)
    pdf.put(slip["subtotal"], RIGHT, last + 9, align="right", family="courier")
    pdf.put("Shipping", SUMMARY_X, last + 17)
    pdf.put(slip["shipping"], RIGHT, last + 17, align="right", family="courier")
    pdf.rule(last + 20)
    pdf.put("Total", SUMMARY_X, last + 25, style="B")
    pdf.put(slip["total"], RIGHT, last + 25, align="right", style="B", family="courier")


def _table_head(pdf: _SlipPDF, baseline: float, rule_y: float) -> None:
    for heading, align, x in COLUMNS:
        pdf.put(heading, x, baseline, align=align, style="B")
    pdf.rule(rule_y)


def _item_row(pdf: _SlipPDF, row: List[str], baseline: float) -> int:
    """One item at a baseline; returns its height in lines (a long name or set wraps to two)."""
    height = 1
    for (heading, align, x), value in zip(COLUMNS, row):
        room = DESCRIPTION_W if heading == "Description" else SET_W if heading == "Set" else None
        lines = _wrap(pdf, value, room) if room else [value]
        for n, line in enumerate(lines):
            pdf.put(line, x, baseline + n * WRAP_STEP, align=align, room=room,
                    family="courier" if heading == "Price" else None)
        height = max(height, len(lines))
    return height


def _wrap(pdf: _SlipPDF, text: str, room: float, max_lines: int = 2) -> List[str]:
    """Splits text at spaces into lines that fit `room` at 10 pt; the last line holds the rest
    (`put` then sets it smaller or cuts it)."""
    pdf.set_font(pdf.sheet_font, "", 10)
    words, lines = pdf.text_for(text).split(), []
    while words:
        line = words.pop(0)
        while words and len(lines) < max_lines - 1 and pdf.get_string_width(f"{line} {words[0]}") <= room:
            line += " " + words.pop(0)
        if len(lines) == max_lines - 1:
            line = " ".join([line] + words)
            words = []
        lines.append(line)
    return lines or [""]


def _qr(pdf: _SlipPDF, url: str) -> None:
    """The QR code as filled squares (sharp at any printer resolution)."""
    matrix = segno.make(url, error="m", micro=False).matrix
    n = len(matrix) + 2 * QR_BORDER
    module = QR_SIZE / n
    pdf.set_fill_color(0)
    for r, cells in enumerate(matrix):
        c = 0
        while c < len(cells):
            if cells[c]:
                start = c
                while c < len(cells) and cells[c]:
                    c += 1
                pdf.rect(QR_X + (start + QR_BORDER) * module, QR_Y + (r + QR_BORDER) * module,
                         (c - start) * module, module, style="F")
            else:
                c += 1


def print_slips(orders: Iterable[Tuple[str, str]], title: Optional[str] = None) -> Tuple[bool, str]:
    """Fetches the orders from ManaPool and prints their packing slips, keeping nothing.

    Args:
        orders (Iterable[Tuple[str, str]]): (order_id, pick sheet letter) pairs, in print order.
        title (Optional[str]): Print job name (never a buyer's name).

    Returns:
        Tuple[bool, str]: (printed, message for the user). Never raises.
    """
    orders = [(oid, key) for oid, key in orders if oid]
    if not orders:
        return False, "No packing slips: no ManaPool orders on this sheet."
    if mode.current_mode() == mode.DEV:
        return False, "Dev mode: packing slips are not printed (they would carry real buyer addresses)."
    if not printing.printer_name():
        return False, f"No packing slips printed: no printer set ({printing.PRINTER_ENV} in .env)."
    try:
        details, errors = manapool_client.fetch_order_details([oid for oid, _ in orders])
    except Exception as e:
        return False, f"No packing slips printed: {e}"
    keys = dict(orders)
    slips = [build_slip(o, keys.get(o.get("id"), "")) for o in details]
    if not slips:
        return False, "No packing slips printed: " + "; ".join(errors)

    fd, path = tempfile.mkstemp(prefix="packing_slips_", suffix=".pdf")
    os.close(fd)
    try:
        render(slips, path)
        ok, message = printing.print_file(path, title=title or f"Packing slips {datetime.datetime.now():%Y-%m-%d %H:%M}")
    except Exception as e:
        ok, message = False, f"Printing failed: {e}"
    finally:
        os.remove(path)
    count = f"{len(slips)} packing slip" + ("" if len(slips) == 1 else "s")
    message = f"{count}: {message}" if ok else f"{count} not printed: {message}"
    if errors:
        message += " Not printed: " + "; ".join(errors)
    return ok and not errors, message


def main() -> None:
    """CLI: prints packing slips for orders waiting to ship (nothing is deducted or saved)."""
    parser = argparse.ArgumentParser(description="Print ManaPool packing slips for orders waiting to ship")
    parser.add_argument("--order", dest="orders", action="append",
                        help="Only this order label (repeatable); default every order waiting to ship")
    args = parser.parse_args()
    items, errors = manapool_client.fetch_unfulfilled_orders()
    for e in errors:
        print(f"[!] {e}", file=sys.stderr)
    seen: Dict[str, str] = {}
    for it in items:
        if args.orders is None or it["order_label"] in args.orders:
            seen.setdefault(it["order_id"], it["order_label"])
    if not seen:
        print("No matching orders waiting to ship.")
        return
    ok, message = print_slips((oid, "") for oid in seen)
    print(message, file=sys.stdout if ok else sys.stderr)


if __name__ == "__main__":
    main()
