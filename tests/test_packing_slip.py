"""Unit tests for packing slips (made-up orders only; no database, network or printer)."""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

from PIL import Image

from station import packing_slip as ps
from station import printing
from tests.pdf_helpers import HAVE_PDFTOTEXT, assert_sheet, pdf_text

ADDRESS = {"name": "Jane Q Sample", "line1": "123 EXAMPLE ST APT 4", "line2": None, "line3": None,
           "city": "Anytown", "state": "NY", "postal_code": "12345", "country": "US"}


def item(name="Lotus Cobra", set_code="BLC", number="229", qty=1, cents=1250, finish="NF", sealed=False):
    if sealed:
        product = {"type": "mtg_sealed", "single": None, "sealed": {"name": name, "set": set_code, "language_id": "EN"}}
    else:
        product = {"type": "mtg_single", "single": {"name": name, "set": set_code, "number": number,
                                                    "condition_id": "NM", "finish_id": finish, "language_id": "EN"}}
    return {"product_id": f"p-{number}", "quantity": qty, "price_cents": cents, "product": product}


def order(items=None, address=None, qr=True, oid="o-1", label="869900-3027613"):
    items = items if items is not None else [item()]
    sub = sum(i["price_cents"] * i["quantity"] for i in items)
    return {"id": oid, "label": label, "created_at": "2026-12-14T17:30:00Z", "shipping_address": address or ADDRESS,
            "receipt_confirmation_url": "https://example.invalid/receipt/abc" if qr else None,
            "payment": {"subtotal_cents": sub, "shipping_cents": 99, "total_cents": sub + 99}, "items": items}


def line_boxes(path):
    """(x0, y0, x1, y1, text) of every text line, in points from the top-left corner."""
    html = subprocess.run(["pdftotext", "-bbox-layout", path, "-"], capture_output=True, text=True, check=True).stdout
    return [(*map(float, m.groups()[:4]), " ".join(re.findall(r">([^<]*)</word>", m.group(5))))
            for m in re.finditer(r'<line xMin="([\d.]+)" yMin="([\d.]+)" xMax="([\d.]+)" yMax="([\d.]+)">(.*?)</line>',
                                 html, re.S)]


class TestSlipContents(unittest.TestCase):
    def test_address_lines(self):
        self.assertEqual(ps.address_lines(ADDRESS), ["Jane Q Sample", "123 EXAMPLE ST APT 4", "Anytown, NY 12345"])
        five = dict(ADDRESS, line2="BLDG 7", line3="SUITE 12", country="CA")
        self.assertEqual(ps.address_lines(five),  # never more than 4 lines: street lines join
                         ["Jane Q Sample", "123 EXAMPLE ST APT 4 BLDG 7 SUITE 12", "Anytown, NY 12345", "CA"])
        self.assertEqual(ps.address_lines(dict(ADDRESS, line2="BLDG 7")),
                         ["Jane Q Sample", "123 EXAMPLE ST APT 4", "BLDG 7", "Anytown, NY 12345"])

    def test_build_slip(self):
        slip = ps.build_slip(order([item("Sword Coast Serpent // Capsizing Wave", "CLB", "99"),
                                    item("Island", "BLB", "370", qty=2, cents=25, finish="FO"),
                                    item("Bloomburrow Play Booster", "BLB", sealed=True, cents=500)]), "F")
        self.assertEqual((slip["key"], slip["label"]), ("F", "869900-3027613"))
        self.assertRegex(slip["date"], r"^12/1[34]/2026$")  # local date of 17:30 UTC
        self.assertEqual(slip["rows"][0], ["1", "Sword Coast Serpent // Capsizing Wave",
                                           "Commander Legends: Battle for Baldur's Gate", "NM", "Non-Foil", "EN", "99",
                                           "$12.50"])
        self.assertEqual(slip["rows"][1][4:], ["Foil", "EN", "370", "$0.50"])  # line price: 2 x $0.25
        self.assertEqual(slip["rows"][2][3:5], ["", ""])  # sealed: no condition or finish
        self.assertEqual((slip["items"], slip["subtotal"], slip["shipping"], slip["total"]),
                         (4, "$18.00", "$0.99", "$18.99"))
        self.assertIsNone(ps.build_slip(order(qr=False))["qr_url"])
        self.assertEqual(ps.set_name("zzzz"), "ZZZZ")


@unittest.skipUnless(HAVE_PDFTOTEXT, "pdftotext is not installed")
class TestSlipLayout(unittest.TestCase):
    """Positions measured on ManaPool's own slip; the address must land in the envelope window."""

    def setUp(self):
        self.out = tempfile.mkdtemp()
        logo = os.path.join(self.out, "logo.png")
        Image.new("RGB", (64, 64), (20, 40, 80)).save(logo)
        self.patches = [mock.patch.object(ps, "STORE_NAME", "Example Cards"), mock.patch.object(ps, "LOGO_PATH", logo)]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        shutil.rmtree(self.out)

    def render(self, *orders, key="F"):
        path = os.path.join(self.out, "slips.pdf")
        ps.render([ps.build_slip(o, key) for o in orders], path)
        return path

    def test_positions_match_manapools_slip(self):
        boxes = {text: (x0, y0, x1, y1) for x0, y0, x1, y1, text in line_boxes(self.render(order()))}
        expected = {  # text: (x0, y0, y1) on ManaPool's slip, in points
            "Jane Q Sample": (99.2, 174.0, 186.8),
            "123 EXAMPLE ST APT 4": (99.2, 188.2, 201.0),
            "Anytown, NY 12345": (99.2, 202.4, 215.2),
            "Purchased from Example Cards": (42.5, 89.9, 101.6),
            "Order Date: 12/14/2026": (381.6, 75.8, 87.4),
            "View order on Mana Pool": (503.3, 95.6, 103.7),
            "Fold": (297.6, 259.4, 268.7),
            "Qty": (45.7, 290.1, 301.8),
            "Total": (34.0, 385.1, 396.7),
        }
        for text, (x0, y0, y1) in expected.items():
            if text == "Order Date: 12/14/2026" and text not in boxes:
                continue  # the local date can be 12/13 west of UTC-17:30
            got = boxes[text]
            self.assertAlmostEqual(got[0], x0, delta=0.3, msg=text)
            self.assertAlmostEqual(got[1], y0, delta=0.3, msg=text)
            self.assertAlmostEqual(got[3], y1, delta=0.3, msg=text)
        self.assertAlmostEqual(boxes["F Mana Pool Order #869900-3027613"][2], 501.3, delta=0.3)  # right-aligned
        self.assertAlmostEqual(boxes["$12.50"][2], 583.7, delta=0.3)

    def test_long_names_wrap_and_long_orders_continue(self):
        many = [item("Sword Coast Serpent // Capsizing Wave", "CLB", str(n)) for n in range(40)]
        path = self.render(order(many))
        text = pdf_text(path)
        self.assertIn("1 Sword Coast Serpent // Commander Legends: Battle NM Non-Foil EN 0 $12.50 "
                      "Capsizing Wave for Baldur's Gate", text)  # whole, wrapped onto a second line
        self.assertIn("F Mana Pool Order #869900-3027613 (continued)", text)
        self.assertIn("40 items", text)
        self.assertGreaterEqual(int(subprocess.run(["pdfinfo", path], capture_output=True, text=True).stdout
                                    .split("Pages:")[1].split()[0]), 2)

    def test_without_a_store_name_or_logo_that_corner_stays_empty(self):
        with mock.patch.object(ps, "STORE_NAME", ""), mock.patch.object(ps, "LOGO_PATH", "/nonexistent/logo.png"):
            text = pdf_text(self.render(order()))
        self.assertNotIn("Purchased from", text)
        self.assertIn("Jane Q Sample", text)

    def test_each_order_on_its_own_page_and_hub_orders_have_no_qr(self):
        path = self.render(order(), order(qr=False, oid="o-2", label="000000-0000002"))
        pages = subprocess.run(["pdftotext", "-layout", path, "-"], capture_output=True, text=True).stdout.split("\f")
        self.assertIn("View order on Mana Pool", pages[0])
        self.assertIn("#000000-0000002", pages[1])
        self.assertNotIn("View order on Mana Pool", pages[1])


class TestPrintSlips(unittest.TestCase):
    def setUp(self):
        self.env = mock.patch.dict(os.environ, {printing.PRINTER_ENV: "Brother_Test", "MTG_MODE": "live"})
        self.env.start()
        self.seen = []

    def tearDown(self):
        self.env.stop()

    def fake_print(self, path, title=None):
        self.seen.append((path, os.path.isfile(path), open(path, "rb").read(5), title))
        return True, "Sent to Brother_Test (request id is Brother_Test-7)."

    def test_prints_one_pdf_and_keeps_nothing(self):
        with mock.patch.object(ps.manapool_client, "fetch_order_details",
                               return_value=([order(), order(oid="o-2")], [])) as fetch, \
                mock.patch.object(ps.printing, "print_file", side_effect=self.fake_print):
            ok, message = ps.print_slips([("o-1", "A"), ("o-2", "B")])
        self.assertTrue(ok)
        self.assertEqual(fetch.call_args[0][0], ["o-1", "o-2"])
        self.assertEqual(message, "2 packing slips: Sent to Brother_Test (request id is Brother_Test-7).")
        path, existed, head, title = self.seen[0]
        self.assertTrue(existed and head == b"%PDF-")
        self.assertFalse(os.path.exists(path))  # deleted once lp had it
        self.assertNotIn("Jane", title)

    def test_failures_are_reported_and_the_file_still_deleted(self):
        with mock.patch.object(ps.manapool_client, "fetch_order_details",
                               return_value=([order()], ["Order o-2: HTTP 500"])), \
                mock.patch.object(ps.printing, "print_file", side_effect=RuntimeError("cups down")) as pf:
            ok, message = ps.print_slips([("o-1", "A"), ("o-2", "B")])
        self.assertFalse(ok)
        self.assertIn("cups down", message)
        self.assertIn("Order o-2: HTTP 500", message)
        self.assertFalse(os.path.exists(pf.call_args[0][0]))

    def test_nothing_fetched_in_dev_mode_without_a_printer_or_orders(self):
        with mock.patch.object(ps.manapool_client, "fetch_order_details") as fetch:
            with mock.patch.dict(os.environ, {"MTG_MODE": "dev"}):
                self.assertIn("Dev mode", ps.print_slips([("o-1", "A")])[1])
            with mock.patch.dict(os.environ, {printing.PRINTER_ENV: ""}):
                self.assertIn("no printer set", ps.print_slips([("o-1", "A")])[1])
            self.assertFalse(ps.print_slips([(None, "A")])[0])
        fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
