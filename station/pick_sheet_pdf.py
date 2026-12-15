"""PDF rendering of printable pick sheets (US Letter, portrait).

A sheet is built as plain data by `pull_list_optimizer.build_pick_sheet` and drawn here:
a header block on page 1 (title, info lines, order legend, notes), then tables whose rows
alternate a light gray fill so a row can be read across the page, with the column header
repeated on every page and "Page n of N" in the footer. A row marked bold (Qty > 1 or foil)
is printed bold across the whole row. Dev-mode sheets carry a black banner on every page.

Text is set in DejaVu Sans (accented and other non-Latin-1 card names print as they are);
without it the core Helvetica font is used and characters it cannot print become '?'.
"""

import os
from typing import Any, Callable, Dict, List, Optional, Sequence

from fpdf import FPDF
from fpdf.enums import XPos, YPos

MARGIN = 36          # Half an inch on every side (points)
FONT_SIZE = 10       # Table and header text
MIN_FONT_SIZE = 6    # A card name too long for its cell shrinks down to this, then is cut
TITLE_SIZE = 15
ROW_H = 14           # Table row height
HEAD_H = 16          # Column header row height
LINE_H = 13          # Header block line height
PAD = 4              # Space between a cell's edge and its text
LABEL_W = 54         # Width of the header block's labels ("Date:", "Stock:", ...)
BAND_FILL = (232, 232, 232)    # Every other table row (light gray on a black-and-white laser)
HEAD_FILL = (180, 180, 180)    # Column header row
DEV_BANNER = "DEV — NOT REAL ORDERS"
DEV_BANNER_NOTE = "Built from a development database. Do not pull cards from it."

FONT_DIRS = ("/usr/share/fonts/truetype/dejavu", "/usr/share/fonts/dejavu", "/usr/share/fonts/TTF")
FONT_FILES = {"": "DejaVuSans.ttf", "B": "DejaVuSans-Bold.ttf"}


def _font_paths() -> Optional[Dict[str, str]]:
    """DejaVu Sans regular and bold font files, or None if they are not installed."""
    for d in FONT_DIRS:
        paths = {style: os.path.join(d, f) for style, f in FONT_FILES.items()}
        if all(os.path.isfile(p) for p in paths.values()):
            return paths
    return None


class _SheetPDF(FPDF):
    """FPDF page with the dev banner and the current table's column header on every page."""

    def __init__(self, dev: bool, footer_text: str):
        super().__init__(orientation="P", unit="pt", format="letter")
        self.dev = dev
        self.footer_text = footer_text
        self.repeat_header: Optional[Callable[[], None]] = None
        self.set_margins(MARGIN, MARGIN, MARGIN)
        self.set_auto_page_break(False)
        self.c_margin = PAD
        self.alias_nb_pages()
        fonts = _font_paths()
        if fonts:
            for style, path in fonts.items():
                self.add_font("DejaVu", style, path)
            self.sheet_font = "DejaVu"
        else:
            self.sheet_font = "helvetica"

    def text_for(self, text: Any) -> str:
        """The text as the font can print it (core fonts only cover Latin-1)."""
        text = str(text)
        if self.sheet_font == "helvetica":
            text = text.replace("—", "-").encode("latin-1", "replace").decode("latin-1")
        return text

    def use(self, style: str = "", size: float = FONT_SIZE) -> None:
        self.set_font(self.sheet_font, style, size)

    @property
    def bottom(self) -> float:
        """Lowest y a table row may reach."""
        return self.h - MARGIN

    def header(self) -> None:
        if self.dev:
            self.set_fill_color(0, 0, 0)
            self.rect(MARGIN, MARGIN, self.epw, 30, style="F")
            self.set_text_color(255, 255, 255)
            self.set_xy(MARGIN, MARGIN + 2)
            self.use("B", 13)
            self.cell(self.epw, 15, self.text_for(DEV_BANNER), align="C", new_x=XPos.LMARGIN, new_y=YPos.NEXT)
            self.use("", 8)
            self.cell(self.epw, 11, self.text_for(DEV_BANNER_NOTE), align="C", new_x=XPos.LMARGIN, new_y=YPos.NEXT)
            self.set_text_color(0, 0, 0)
            self.set_xy(MARGIN, MARGIN + 36)
        if self.repeat_header:
            self.repeat_header()

    def footer(self) -> None:
        self.set_xy(MARGIN, self.h - MARGIN + 8)
        self.use("", 8)
        self.set_text_color(90, 90, 90)
        self.cell(self.epw / 2, 10, self.text_for(self.footer_text), align="L")
        self.cell(self.epw / 2, 10, f"Page {self.page_no()} of {{nb}}", align="R")
        self.set_text_color(0, 0, 0)


def render(sheet: Dict[str, Any], path: str) -> None:
    """Writes a sheet built by `pull_list_optimizer.build_pick_sheet` to a PDF file.

    Args:
        sheet (Dict[str, Any]): 'title', 'dev', 'footer', 'info' [(label, text, bold)],
            'orders' [str], 'notes' [str], 'tables' [{'heading', 'columns', 'align', 'fit', 'rows'}],
            each row {'cells': [...], 'bold': bool}.
        path (str): Destination .pdf file.
    """
    pdf = _SheetPDF(sheet["dev"], sheet["footer"])
    pdf.set_title(sheet["title"])
    pdf.set_creator("mtg_scanner")
    pdf.add_page()

    pdf.use("B", TITLE_SIZE)
    pdf.cell(pdf.epw, 22, pdf.text_for(sheet["title"]), new_x=XPos.LMARGIN, new_y=YPos.NEXT)
    for label, text, bold in sheet["info"]:
        _labelled(pdf, f"{label}:", text, bold)
    if sheet["orders"]:
        _order_legend(pdf, sheet["orders"])
    for note in sheet["notes"]:
        _labelled(pdf, "[!]", note, False)
    pdf.ln(8)

    for table in sheet["tables"]:
        _table(pdf, table)
    pdf.output(path)


def _labelled(pdf: _SheetPDF, label: str, text: str, bold: bool) -> None:
    """One header-block line: the label, then the text wrapped to the page."""
    pdf.use("")
    pdf.cell(LABEL_W, LINE_H, pdf.text_for(label))
    pdf.use("B" if bold else "")
    pdf.multi_cell(pdf.epw - LABEL_W, LINE_H, pdf.text_for(text), align="L",
                   new_x=XPos.LMARGIN, new_y=YPos.NEXT)


def _order_legend(pdf: _SheetPDF, orders: Sequence[str]) -> None:
    """The order keys and labels in as many columns as fit, read down each column."""
    pdf.use("")
    room = pdf.epw - LABEL_W
    col_w = max(pdf.get_string_width(pdf.text_for(o)) for o in orders) + 2 * PAD + 14
    cols = max(1, min(len(orders), int(room // col_w)))
    rows = -(-len(orders) // cols)
    for r in range(rows):
        pdf.cell(LABEL_W, LINE_H, "Orders:" if r == 0 else "")
        for c in range(cols):
            n = c * rows + r
            if n < len(orders):
                pdf.cell(room / cols, LINE_H, pdf.text_for(orders[n]))
        pdf.ln(LINE_H)


def _table(pdf: _SheetPDF, table: Dict[str, Any]) -> None:
    """A banded table: its heading, the column header (repeated on each page), then the rows."""
    columns, align, rows = table["columns"], table["align"], table["rows"]
    widths = _column_widths(pdf, columns, rows, table.get("fit"))

    def draw_header() -> None:
        _row(pdf, widths, align, columns, bold=True, fill=HEAD_FILL, h=HEAD_H)

    heading_h = LINE_H + 4 if table.get("heading") else 0
    if pdf.get_y() + heading_h + HEAD_H + ROW_H > pdf.bottom:  # keep heading, header and a row together
        pdf.add_page()
    if table.get("heading"):
        pdf.ln(6)
        pdf.use("B")
        pdf.cell(pdf.epw, LINE_H, pdf.text_for(table["heading"]), new_x=XPos.LMARGIN, new_y=YPos.NEXT)
        pdf.ln(2)
    draw_header()
    pdf.repeat_header = draw_header
    for n, row in enumerate(rows):
        if pdf.get_y() + ROW_H > pdf.bottom:
            pdf.add_page()
        _row(pdf, widths, align, row["cells"], bold=row["bold"], fill=BAND_FILL if n % 2 else None, h=ROW_H)
    pdf.repeat_header = None


def _column_widths(pdf: _SheetPDF, columns: List[str], rows: List[Dict[str, Any]], fit: Optional[int]) -> List[float]:
    """Each column as wide as its widest bold cell; the `fit` column takes the rest of the page."""
    pdf.use("B")
    widths = [
        max([pdf.get_string_width(pdf.text_for(h))] + [pdf.get_string_width(pdf.text_for(r["cells"][i])) for r in rows])
        + 2 * PAD + 2
        for i, h in enumerate(columns)
    ]
    if fit is not None:
        widths[fit] = max(60.0, pdf.epw - sum(w for i, w in enumerate(widths) if i != fit))
    return widths


def _row(pdf: _SheetPDF, widths: List[float], align: List[str], cells: List[Any], bold: bool,
         fill: Optional[tuple], h: float) -> None:
    """One table row at the current y, its fill behind every cell."""
    y = pdf.get_y()
    if fill:
        pdf.set_fill_color(*fill)
        pdf.rect(MARGIN, y, sum(widths), h, style="F")
    pdf.set_x(MARGIN)
    style = "B" if bold else ""
    for w, a, value in zip(widths, align, cells):
        text = _fit(pdf, pdf.text_for(value), w - 2 * PAD, style)
        pdf.cell(w, h, text, align=a)
    pdf.set_xy(MARGIN, y + h)


def _fit(pdf: _SheetPDF, text: str, room: float, style: str) -> str:
    """Sets the font for a cell: full size if the text fits, else smaller, else cut with '...'."""
    pdf.use(style)
    width = pdf.get_string_width(text)
    if width <= room:
        return text
    size = max(MIN_FONT_SIZE, int(FONT_SIZE * room / width * 2) / 2)
    pdf.use(style, size)
    if pdf.get_string_width(text) <= room:
        return text
    ellipsis = "…" if pdf.sheet_font != "helvetica" else "..."
    while text and pdf.get_string_width(text + ellipsis) > room:
        text = text[:-1]
    return text.rstrip() + ellipsis
