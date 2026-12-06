"""Pure unit tests for the stock check (no database, no network)."""

import datetime
import os
import shutil
import tempfile
import unittest
from unittest import mock

from station import stock_check


def row(pid, qty, name="Card", box="M1", index=1):
    return {"product_id": pid, "quantity": qty, "name": name, "set_code": "tst", "collector_number": "1",
            "is_foil": False, "box_label": box, "section_label": "Sec-1", "index_num": index}


def order_item(order_id, pid, qty):
    return {"order_id": order_id, "order_label": f"L-{order_id}", "manapool_product_id": pid, "Qty": qty}


class TestCheck(unittest.TestCase):
    def run_check(self, rows, live, items, deducted=(), errors=()):
        listings = [{"product_type": t, "product_id": pid, "quantity": q} for pid, (q, t) in live.items()]
        with mock.patch.object(stock_check.audit, "load_rows", return_value=rows), \
                mock.patch.object(stock_check.manapool_client, "fetch_seller_inventory", return_value=listings), \
                mock.patch.object(stock_check.manapool_client, "fetch_unfulfilled_orders",
                                  return_value=(items, list(errors))), \
                mock.patch.object(stock_check.pull_list_optimizer, "picked_orders",
                                  return_value={o: {} for o in deducted}):
            return stock_check.check()

    def test_orders_waiting_for_a_sheet_are_not_drift(self):
        # p1: 2 sold, sheet not built yet; p2: sheet built (deducted), not shipped; sealed is ignored.
        report = self.run_check(
            [row("p1", 3), row("p2", 1, index=2), row("p2", 0, index=3)],
            {"p1": (1, "mtg_single"), "p2": (1, "mtg_single"), "s1": (4, "mtg_sealed")},
            [order_item("a", "p1", 2), order_item("b", "p2", 1)], deducted=["b"])
        self.assertEqual(report["drift"], [])
        self.assertEqual((report["orders_waiting"], report["cards_waiting"], report["orders_deducted"]), (1, 2, 1))

    def test_shipped_without_a_sheet_and_cancellations_are_drift(self):
        report = self.run_check(
            [row("p1", 5, name="Shipped"), row("p2", 0, name="Cancelled", index=2)],
            {"p1": (3, "mtg_single"), "p2": (1, "mtg_single"), "p3": (2, "mtg_single")}, [])
        diffs = {d["product_id"]: d["difference"] for d in report["drift"]}
        self.assertEqual(diffs, {"p1": 2, "p2": -1, "p3": -2})
        self.assertEqual(report["drift_cards"], 5)
        shipped = next(d for d in report["drift"] if d["product_id"] == "p1")
        self.assertEqual(shipped["locations"], ["M1 Sec-1 #001"])

    def test_order_read_errors_are_kept(self):
        report = self.run_check([row("p1", 1)], {"p1": (1, "mtg_single")}, [], errors=["HTTP 500"])
        self.assertEqual(report["errors"], ["HTTP 500"])


class TestReport(unittest.TestCase):
    def setUp(self):
        self.out = tempfile.mkdtemp()
        self.now = datetime.datetime(2026, 12, 6, 9, 0)
        self.ok = {"checked_at": "2026-12-06T03:05:00", "products": 10, "orders_waiting": 1, "cards_waiting": 2,
                   "orders_deducted": 0, "drift": [], "drift_cards": 0, "errors": []}

    def tearDown(self):
        shutil.rmtree(self.out)

    def test_header_levels(self):
        drift = {**self.ok, "drift": [{"product_id": "p1"}], "drift_cards": 3}
        cases = [
            (None, "warn", "never run"),
            ({**self.ok, "errors": ["HTTP 500"]}, "alert", "incomplete"),
            (drift, "alert", "1 products (3 cards) differ"),
            ({**self.ok, "checked_at": "2026-12-04T03:05:00"}, "warn", "nightly cron"),
            (self.ok, "ok", "1 orders waiting"),
        ]
        for report, level, text in cases:
            line, got = stock_check.header_line(report, now=self.now)
            self.assertEqual(got, level, line)
            self.assertIn(text, line)

    def test_saved_report_is_the_latest(self):
        path = os.path.join(self.out, "sub", "stock_check.json")
        self.assertIsNone(stock_check.load_latest(path))
        stock_check.save(self.ok, path)
        self.assertEqual(stock_check.load_latest(path), self.ok)

    def test_summary_lists_drift(self):
        d = {"product_id": "p1", "name": "Shipped", "set_code": "TST", "number": "1", "foil": False,
             "locations": ["M1 Sec-1 #001"], "database": 5, "manapool": 3, "waiting": 0, "difference": 2}
        lines = stock_check.summary_lines({**self.ok, "drift": [d], "drift_cards": 2})
        self.assertTrue(any("Shipped" in l and "+2" in l and "M1 Sec-1 #001" in l for l in lines))
        self.assertIn("Database matches ManaPool.", stock_check.summary_lines(self.ok))


if __name__ == "__main__":
    unittest.main()
