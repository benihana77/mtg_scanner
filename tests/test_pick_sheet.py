"""Pure unit tests for the printable order pick sheet (no database, no network)."""

import datetime
import os
import shutil
import tempfile
import unittest
from unittest import mock

from station import pick_sheet_pdf
from station import pull_list_optimizer as plo
from tests.pdf_helpers import assert_sheet, pdf_text

LONG_NAME = "Sakashima of a Thousand Faces, the Long-Named"


def pick(box, set_code, section, index, name, number, qty, order, foil=False):
    return {"inventory_id": index, "box_label": box, "set_code": set_code, "section_label": section,
            "index_num": index, "name": name, "collector_number": number, "is_foil": foil,
            "condition": "NM", "qty_to_pull": qty, "order_label": order, "order_id": f"id-{order}"}


class TestPickSheet(unittest.TestCase):
    def setUp(self):
        self.out = tempfile.mkdtemp()
        self.allocated = [
            pick("M2", "MID", "Sec-1", 45, "Curse of Surveillance", "46", 1, "759534-2667749"),
            pick("M17", "CMM", "Sec-2", 112, LONG_NAME, "89", 2, "764655-2684884", foil=True),
            pick("M19", "ZNR", "TOKEN-2", 8, "Insect // Cat Beast", "5-10", 1, "759534-2667749"),
        ]
        self.unallocated = [{"Description": "Asmoranomardicadaistinaculdacar " * 2, "Set": "MH2", "Number": "186",
                             "is_foil": False, "missing_qty": 1, "order_label": "764655-2684884"}]

    def tearDown(self):
        shutil.rmtree(self.out)

    def build(self, orders=True, **kwargs):
        return plo.build_pick_sheet(
            self.allocated, self.unallocated,
            orders=plo.summarize_orders(self.allocated, self.unallocated) if orders else None, **kwargs)

    def test_columns_in_walk_order_without_idx_or_done(self):
        main = self.build()["tables"][0]
        self.assertEqual(main["columns"], ["Box", "Set", "Sec", "Qty", "Card Name", "Num", "Fin", "Ord"])
        rows = [r["cells"] for r in main["rows"]]
        self.assertEqual([r[0] for r in rows], ["M2", "M17", "M19"])
        self.assertEqual([r[3] for r in rows], [1, 2, 1])
        self.assertEqual([r[-1] for r in rows], ["A", "B", "A"])
        self.assertEqual(rows[1][4], LONG_NAME)  # whole, not cut
        self.assertEqual(rows[1][6], "FOIL")

    def test_rows_with_more_than_one_copy_or_a_foil_are_bold(self):
        self.allocated = [
            pick("M1", "AAA", "Sec-1", 1, "Single", "1", 1, "L-1"),
            pick("M1", "AAA", "Sec-1", 2, "Three Copies", "2", 3, "L-1"),
            pick("M1", "AAA", "Sec-1", 3, "Shiny", "3", 1, "L-1", foil=True),
            pick("M1", "AAA", "Sec-1", 4, "Foil", "4", 1, "L-1"),  # a card named Foil, not a foil
        ]
        self.unallocated = [
            {"Description": "Two Short", "Set": "AAA", "Number": "5", "is_foil": False, "missing_qty": 2,
             "order_label": "L-1"},
            {"Description": "One Short", "Set": "AAA", "Number": "6", "is_foil": False, "missing_qty": 1,
             "order_label": "L-1"},
        ]
        main, missing = self.build()["tables"]
        self.assertEqual([r["bold"] for r in main["rows"]], [False, True, True, False])
        self.assertEqual([r["bold"] for r in missing["rows"]], [True, False])

    def test_header_block_and_order_legend(self):
        sheet = self.build(stock_line="Deducted at build", source_label="ManaPool Live API Orders",
                           now=datetime.datetime(2026, 12, 14, 9, 5))
        self.assertEqual([i[0] for i in sheet["info"]], ["Date", "Source", "Total", "Path", "Stock"])
        self.assertEqual(sheet["info"][0][1], "2026-12-14 09:05")
        self.assertEqual(sheet["info"][2][1], "4 cards to pull across 3 pick steps")
        self.assertNotIn("Index", sheet["info"][3][1])
        self.assertEqual(sheet["info"][4], ("Stock", "Deducted at build", True))
        self.assertEqual(sheet["orders"], ["A  759534-2667749  2 cards", "B  764655-2684884  2 cards, 1 MISSING"])
        self.assertNotIn("Stock", [i[0] for i in self.build()["info"]])

    def test_missing_and_already_picked_tables(self):
        sheet = self.build(already_picked=[{"order_label": "750676-2640391",
                                            "picked_at": datetime.datetime(2026, 11, 4, 18, 2)}])
        _, missing, picked = sheet["tables"]
        self.assertIn("OUT OF STOCK", missing["heading"])
        self.assertEqual(missing["columns"], ["Set", "Missing", "Card Name", "Num", "Fin", "Ord"])
        self.assertEqual(missing["rows"][0]["cells"][-1], "B")
        self.assertIn("ALREADY PICKED", picked["heading"])
        self.assertEqual(picked["rows"][0]["cells"], ["750676-2640391", "2026-11-04 18:02"])

    def test_picklist_csv_sheet_has_no_order_column(self):
        sheet = self.build(orders=False)
        self.assertEqual(sheet["orders"], [])
        self.assertNotIn("Ord", sheet["tables"][0]["columns"])
        self.assertNotIn("Ord", sheet["tables"][1]["columns"])

    def test_pdf_file_says_it_all_and_never_overwrites(self):
        first = plo.generate_pick_sheet_file(
            self.allocated, self.unallocated, output_dir=self.out, stock_line="Deducted at build",
            orders=plo.summarize_orders(self.allocated, self.unallocated),
            notes=["A long warning that has to wrap onto a second line rather than run off the edge of the page "
                   "when the sheet is printed."])
        second = plo.generate_pick_sheet_file(self.allocated, [], output_dir=self.out)
        self.assertNotEqual(first, second)
        self.assertTrue(first.endswith(".pdf") and os.path.basename(first).startswith("pick_sheet_"))
        assert_sheet(self, first,
                     contains=["Stock: Deducted at build", LONG_NAME, "B 764655-2684884 2 cards, 1 MISSING",
                               "OUT OF STOCK", "when the sheet is printed.", "Page 1 of 1"],
                     absent=["Idx", "Done", "[ ]"])
        assert_sheet(self, second, absent=["Stock:", "Ord"])

    def test_long_sheet_repeats_the_column_header_on_every_page(self):
        many = [pick("M1", "AAA", "Sec-1", n, f"Card {n}", str(n), 1, "L-1") for n in range(120)]
        path = plo.generate_pick_sheet_file(many, [], output_dir=self.out, orders=plo.summarize_orders(many, []))
        text = pdf_text(path)
        if text is None:
            self.skipTest("pdftotext is not installed")
        pages = text.count("Box Set Sec Qty Card Name Num Fin Ord")
        self.assertGreaterEqual(pages, 3)
        self.assertIn(f"Page {pages} of {pages}", text)
        self.assertIn("Card 119", text)

    def test_stock_line_says_whether_deducted(self):
        res = {"source": "api", "committed": True, "orders_deducted": ["A", "B"], "orders_skipped": ["C"]}
        self.assertIn("2 orders recorded (already deducted by another run: C)", plo._stock_line(res, True))
        self.assertEqual(plo._stock_line({**res, "committed": False}, False), "NOT deducted (preview only)")
        self.assertIn("Nothing deducted", plo._stock_line({**res, "committed": False}, True))
        self.assertIsNone(plo._stock_line({**res, "source": "csv", "committed": False}, False))


class TestPdfRendering(unittest.TestCase):
    def setUp(self):
        self.out = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.out)

    def test_a_name_too_long_shrinks_then_is_cut(self):
        pdf = pick_sheet_pdf._SheetPDF(dev=False, footer_text="")
        pdf.add_page()
        self.assertEqual(pick_sheet_pdf._fit(pdf, "Short", 100, ""), "Short")
        self.assertEqual(pdf.font_size_pt, pick_sheet_pdf.FONT_SIZE)
        name = "Sword Coast Serpent // Capsizing Wave"
        room = pdf.get_string_width(name) * 0.8
        self.assertEqual(pick_sheet_pdf._fit(pdf, name, room, ""), name)
        self.assertLess(pdf.font_size_pt, pick_sheet_pdf.FONT_SIZE)
        cut = pick_sheet_pdf._fit(pdf, name, 40, "B")
        self.assertTrue(cut.endswith("…") and len(cut) < len(name))
        self.assertEqual(pdf.font_size_pt, pick_sheet_pdf.MIN_FONT_SIZE)
        self.assertLessEqual(pdf.get_string_width(cut), 40)

    def test_without_dejavu_the_core_font_is_used(self):
        rows = [pick("M6", "LTC", "Sec-2", 25, "Gríma, Saruman's Footman — 一", "57", 1, "L-1")]
        with mock.patch.object(pick_sheet_pdf, "_font_paths", return_value=None):
            path = plo.generate_pick_sheet_file(rows, [], output_dir=self.out)
        assert_sheet(self, path, contains=["Gríma, Saruman's Footman - ?"])


class TestOrderKeys(unittest.TestCase):
    def test_keys_run_a_to_z_then_double(self):
        self.assertEqual([plo.order_key(n) for n in (0, 1, 25, 26, 27, 51, 52)],
                         ["A", "B", "Z", "AA", "AB", "AZ", "BA"])

    def test_commit_sheet_accepts_sheet_keys(self):
        allocated = [pick("M2", "MID", "Sec-1", 1, "One", "1", 1, "L-1"),
                     pick("M2", "MID", "Sec-1", 2, "Two", "2", 1, "L-2")]
        res = {"source": "api", "ledgered": True, "allocated_items": allocated, "unallocated_items": [],
               "orders": plo.summarize_orders(allocated, [])}
        done = {"lines_updated": 1, "orders_recorded": ["L-2"], "orders_skipped": []}
        with mock.patch.object(plo, "commit_pick_deductions", return_value=done) as commit:
            plo.commit_sheet(res, ["b"])
        self.assertEqual([p["order_label"] for p in commit.call_args[0][0]], ["L-2"])


if __name__ == "__main__":
    unittest.main()
