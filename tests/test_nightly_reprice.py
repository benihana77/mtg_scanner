"""Pure unit tests for the nightly repricer's rules, whole-run stop and shadow prices (no database, no network)."""

import csv
import datetime
import json
import os
import tempfile
import unittest
from unittest import mock

from station import manapool_client
from station import nightly_reprice
from station import notify
from station import price_reviews
from station import repricer

_GUARDS = []


def setUpModule():
    """No test here may reach the database, ManaPool or any other network service."""
    import requests
    from station import db
    for target, name in [(db, "get_db_cursor"), (requests, "get"), (requests, "post"), (requests, "request")]:
        g = mock.patch.object(target, name, side_effect=AssertionError(f"unit test reached {target.__name__}.{name}"))
        g.start()
        _GUARDS.append(g)


def tearDownModule():
    for g in _GUARDS:
        g.stop()


CONFIG = {
    "pricing": {"adjustment_pct": -1.0, "floor": 0.15},
    "review": {"max_auto_change_pct": 30.0, "max_auto_change_dollars": 0.50},
    "risers": {"window_days": 7, "low_vs_market_ratio": 1.5, "supply_drop_pct": 50.0,
               "market_rise_pct": 50.0, "market_rise_dollars": 0.25},
    "feed": {"max_age_hours": 24},
    "nightly": {"mode": "shadow", "max_change_dollars": 3.0, "max_drop_pct": 20.0, "max_drop_dollars": 0.50,
                "max_week_pct": 30.0, "max_week_dollars": 0.75, "repeat_pct": 10.0,
                "stop": {"min_priced_pct": 98.0, "max_moved_pct": 4.0, "max_value_change_pct": 2.0, "max_reviews": 25}},
}


def product(pid, listed, qty=1, sid=None):
    return {"product_id": pid, "scryfall_id": sid or pid, "is_combo": False, "is_foil": False, "quantity": qty,
            "listed_cents": listed, "name": pid, "set_code": "SET", "collector_number": "1"}


def feed_row(market):
    return {"scryfall_id": None, "price_cents_nm": None, "price_market": market, "price_cents_nm_foil": None,
            "price_market_foil": None, "available_quantity": 9}


class TestChangeReason(unittest.TestCase):
    def reason(self, current, target, reference=None):
        return price_reviews.change_reason(current, target, reference, CONFIG)

    def test_routine_changes(self):
        for case in [(100, 100), (None, 500), (15, 23), (1000, 1290), (1000, 1300), (1000, 800), (200, 150)]:
            self.assertIsNone(self.reason(*case), case)

    def test_dollar_cap_applies_at_any_percent(self):
        self.assertIn("$3.00", self.reason(10000, 9600))   # only -4%
        self.assertIsNone(self.reason(10000, 9700))        # exactly $3.00

    def test_drops_are_tighter_than_rises(self):
        self.assertIn("drops", self.reason(400, 300))      # -25%, -$1.00
        self.assertIsNone(self.reason(400, 500))           # +25%, +$1.00

    def test_slow_slide(self):
        self.assertIsNone(self.reason(400, 350, reference=400))
        self.assertIn("week", self.reason(350, 300, reference=500))   # -14% tonight, -40% in a week
        self.assertIsNone(self.reason(280, 300, reference=500))       # recovering, not sliding
        self.assertIsNone(self.reason(20, 15, reference=30))          # cents


class TestSupersedeSettled(unittest.TestCase):
    def settled(self, plan, pending_ids):
        closed = []
        with mock.patch.multiple(price_reviews, list_pending=lambda: [{"product_id": p} for p in pending_ids],
                                 supersede=lambda ids: closed.extend(ids) or len(closed)):
            price_reviews.supersede_settled(plan, {}, CONFIG)
        return closed

    def test_review_the_shadow_has_since_taken_is_closed(self):
        # Dec 29: real price $3.81, shadow already at $4.59, the last step to $5.10 is automatic.
        plan = [{"product_id": "pb", "status": "auto", "listed_cents": 459, "real_listed_cents": 381,
                 "target_cents": 510}]
        self.assertEqual(self.settled(plan, ["pb"]), ["pb"])

    def test_review_still_needed_stays_pending(self):
        plan = [{"product_id": "rh", "status": "review", "listed_cents": 68, "real_listed_cents": 68,
                 "target_cents": 15}]
        self.assertEqual(self.settled(plan, ["rh"]), [])


class TestStop(unittest.TestCase):
    def plan(self, products, feed):
        plan = repricer.plan_reprice(products, feed, {}, {}, CONFIG)
        nightly_reprice.apply_review_rules(plan, {}, CONFIG)
        return nightly_reprice.stop_reasons(nightly_reprice.measure(plan), CONFIG)

    def test_normal_night(self):
        products = [product(f"p{i}", 99) for i in range(100)]
        feed = {p["scryfall_id"]: feed_row(100) for p in products}
        feed["p0"] = feed_row(120)
        self.assertEqual(self.plan(products, feed), [])

    def test_half_price_feed_stops_even_when_each_change_is_small(self):
        products = [product(f"p{i}", 80) for i in range(100)]
        reasons = self.plan(products, {p["scryfall_id"]: feed_row(40) for p in products})
        self.assertEqual(len(reasons), 2)  # moved, value; every change is -$0.40, so none need review

    def test_missing_cards_and_empty_feed_stop(self):
        products = [product(f"p{i}", 99) for i in range(100)]
        self.assertIn("could be priced", self.plan(products, {f"p{i}": feed_row(100) for i in range(90)})[0])
        self.assertIn("could be priced", self.plan(products, {})[0])
        self.assertTrue(self.plan([], {}))


class TestShadow(unittest.TestCase):
    def test_real_price_change_resets_shadow_price(self):
        shadow = {"same": (100, 130), "changed": (100, 130)}
        out = nightly_reprice.with_shadow_prices([product("same", 100), product("changed", 110), product("new", 50)], shadow)
        self.assertEqual([(p["listed_cents"], p["real_listed_cents"]) for p in out], [(130, 100), (110, 110), (50, 50)])

    def run_night(self, d, market, products):
        """One run with the database and ManaPool faked; returns (result, saved reviews)."""
        saved = []
        now = datetime.datetime.now(datetime.timezone.utc)

        def save(items, pct):
            saved.extend(items)
            return {"saved": len(items), "already_rejected": 0}

        with mock.patch.multiple(repricer, check_drift=lambda: {"price_drift": [], "not_listed": [], "qty_drift": []},
                                 load_feed=lambda c: (now, {k: feed_row(v) for k, v in market.items()}),
                                 load_products=lambda: products, load_history_starts=lambda w: {}, load_pins=lambda: {}), \
             mock.patch.multiple(price_reviews, is_ready=lambda: True, approved_since=lambda w: {},
                                 supersede_settled=lambda *a: 0, save_pending=save), \
             mock.patch.object(manapool_client, "_post_inventory", side_effect=AssertionError("pushed!")):
            res = nightly_reprice.run(CONFIG, d, os.path.join(d, "shadow.json"))
        return res, saved

    def test_nights_build_on_each_other_and_push_nothing(self):
        products = [product(f"p{i}", 99) for i in range(200)]
        base = {p["product_id"]: 100 for p in products}
        with tempfile.TemporaryDirectory() as d:
            res, _ = self.run_night(d, {**base, "p0": 110}, products)
            self.assertEqual((res["stopped"], res["changes"], res["reviews"]), ([], 1, 0))
            res, _ = self.run_night(d, {**base, "p0": 110}, products)
            self.assertEqual(res["changes"], 0)   # already "made" last night
            res, saved = self.run_night(d, {**base, "p0": 220}, products)
            self.assertEqual(res["reviews"], 1)
            self.assertEqual((saved[0]["listed_cents"], saved[0]["target_cents"]), (99, 218))  # queue holds the real price

    def test_stopped_run_saves_nothing(self):
        products = [product(f"p{i}", 99) for i in range(50)]
        with tempfile.TemporaryDirectory() as d:
            res, saved = self.run_night(d, {p["product_id"]: 300 for p in products}, products)
            self.assertTrue(res["stopped"])
            self.assertEqual(saved, [])
            self.assertFalse(os.path.exists(os.path.join(d, "shadow.json")))
            with open(res["report"], encoding="utf-8") as f:
                self.assertIn("STOPPED", f.read())

    def test_unknown_mode_is_refused_before_anything_runs(self):
        with mock.patch.object(price_reviews, "is_ready", side_effect=AssertionError("touched the database")):
            for bad in ("auto", "LIVE", ""):
                with self.assertRaises(ValueError):
                    nightly_reprice.run({**CONFIG, "nightly": {**CONFIG["nightly"], "mode": bad}})


LIVE = {**CONFIG, "nightly": {**CONFIG["nightly"], "mode": "live"}}


class TestLive(unittest.TestCase):
    def run_live(self, d, market, products, live_after=None, drift=None):
        """One live run with every database and ManaPool call faked.

        live_after: product_id -> cents ManaPool returns on read-back (default: what was pushed).
        Returns (result, pushed changes, database updates, saved reviews).
        """
        pushed, updated, saved = {}, {}, []
        now = datetime.datetime.now(datetime.timezone.utc)

        def push(changes):
            pushed.update(changes)
            return len(changes), []

        def read_back():
            prices = {p["product_id"]: p["listed_cents"] for p in products}
            prices.update(pushed if live_after is None else live_after)
            return [{"product_id": k, "price_cents": v} for k, v in prices.items()]

        def save(items, pct):
            saved.extend(items)
            return {"saved": len(items), "already_rejected": 0}

        with mock.patch.multiple(repricer, check_drift=lambda: drift or {"price_drift": [], "not_listed": [], "qty_drift": []},
                                 load_feed=lambda c: (now, {k: feed_row(v) for k, v in market.items()}),
                                 load_products=lambda: products, load_history_starts=lambda w: {}, load_pins=lambda: {},
                                 set_listed_prices=updated.update, LOCK_PATH=os.path.join(d, "reprice.lock")), \
             mock.patch.multiple(price_reviews, is_ready=lambda: True, approved_since=lambda w: {},
                                 supersede_settled=lambda *a: 0, save_pending=save), \
             mock.patch.multiple(manapool_client, push_prices=push, fetch_seller_inventory=read_back):
            res = nightly_reprice.run(LIVE, d, os.path.join(d, "shadow.json"))
        return res, pushed, updated, saved

    def test_pushes_changes_writes_undo_and_updates_database(self):
        products = [product(f"p{i}", 99) for i in range(300)] + [product("spike", 99)]
        market = {p["product_id"]: 100 for p in products}
        market.update({"p0": 110, "spike": 300})
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "shadow.json"), "w") as f:
                json.dump({"p1": [99, 500]}, f)
            res, pushed, updated, saved = self.run_live(d, market, products)
            self.assertEqual(pushed, {"p0": 109})                 # the spike waits for review
            self.assertEqual(updated, {"p0": 109})
            self.assertEqual([i["product_id"] for i in saved], ["spike"])
            self.assertEqual((res["mode"], res["pushed"], res["verified"], res["mismatches"]), ("live", 1, 1, 0))
            self.assertFalse(os.path.exists(os.path.join(d, "shadow.json")))   # shadow prices are not used live
            with open(res["undo"], newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual([(r["product_id"], r["old_cents"], r["new_cents"]) for r in rows], [("p0", "99", "109")])
            title, message, priority = nightly_reprice.summary_message(res, [])
            self.assertEqual((title, priority), ("Nightly repricer", notify.QUIET))
            self.assertIn("1 prices changed, all read back", message)

    def test_mismatch_updates_only_read_back_prices_and_alerts(self):
        products = [product(f"p{i}", 99) for i in range(100)]
        market = {p["product_id"]: 100 for p in products}
        market.update({"p0": 110, "p1": 110})
        with tempfile.TemporaryDirectory() as d:
            res, pushed, updated, _ = self.run_live(d, market, products, live_after={"p0": 109, "p1": 99})
            self.assertEqual(set(pushed), {"p0", "p1"})
            self.assertEqual(updated, {"p0": 109})
            self.assertEqual(res["mismatches"], 1)
            title, message, priority = nightly_reprice.summary_message(res, [])
            self.assertEqual((title, priority), ("Nightly repricer: PUSH PROBLEMS", notify.NORMAL))
            self.assertIn("undo", message)
            self.assertEqual(nightly_reprice.status_line(res, 0)[1], "alert")

    def test_stopped_or_drifted_run_pushes_nothing(self):
        products = [product(f"p{i}", 99) for i in range(50)]
        with tempfile.TemporaryDirectory() as d:
            res, pushed, updated, saved = self.run_live(d, {p["product_id"]: 300 for p in products}, products)
            self.assertTrue(res["stopped"])
            self.assertEqual((pushed, updated, saved), ({}, {}, []))
            self.assertNotIn("undo", res)
            drift = {"price_drift": [{"product_id": "p0"}], "not_listed": [], "qty_drift": []}
            res, pushed, _, _ = self.run_live(d, {p["product_id"]: 101 for p in products}, products, drift=drift)
            self.assertIn("differ", res["stopped"][0])
            self.assertEqual(pushed, {})

    def test_lock_held_by_another_run_stops_before_reading_anything(self):
        with tempfile.TemporaryDirectory() as d:
            lock = os.path.join(d, "reprice.lock")
            with mock.patch.object(repricer, "LOCK_PATH", lock), repricer.price_lock(), \
                 mock.patch.object(price_reviews, "is_ready", lambda: True), \
                 mock.patch.object(repricer, "check_drift", side_effect=AssertionError("ran while locked")):
                with self.assertRaises(RuntimeError):
                    nightly_reprice.run(LIVE, d, os.path.join(d, "shadow.json"))
                with self.assertRaises(RuntimeError):
                    repricer.run_reprice(config=CONFIG, output_dir=d)


class TestUndo(unittest.TestCase):
    def write(self, d):
        path = os.path.join(d, "undo.csv")
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(nightly_reprice.UNDO_FIELDS)
            w.writerows([["a", "A", "SET", "1", "NF", 1, 99, 109], ["b", "B", "SET", "2", "NF", 1, 50, 60],
                         ["c", "C", "SET", "3", "FOIL", 1, 200, 210]])
        return path

    def test_only_prices_still_at_the_nights_value_go_back(self):
        with tempfile.TemporaryDirectory() as d:
            restore, skipped = nightly_reprice.plan_undo(self.write(d), {"a": 109, "b": 75})
            self.assertEqual(restore, {"a": 99})
            self.assertEqual(len(skipped), 2)
            self.assertIn("$0.75", skipped[0])
            self.assertIn("no longer listed", skipped[1])

    def test_undo_pushes_on_yes_only(self):
        with tempfile.TemporaryDirectory() as d:
            path = self.write(d)
            pushed, updated = {}, {}

            def push(changes):
                pushed.update(changes)
                return len(changes), []

            live = [{"product_id": "a", "price_cents": 109}, {"product_id": "b", "price_cents": 60},
                    {"product_id": "c", "price_cents": 210}]
            with mock.patch.object(repricer, "LOCK_PATH", os.path.join(d, "reprice.lock")), \
                 mock.patch.object(repricer, "set_listed_prices", updated.update), \
                 mock.patch.multiple(manapool_client, push_prices=push, fetch_seller_inventory=lambda: live):
                self.assertEqual(nightly_reprice.undo(path, confirm=lambda q: "n")["pushed"], 0)
                self.assertEqual(pushed, {})
                res = nightly_reprice.undo(path, confirm=lambda q: "y")
            self.assertEqual(pushed, {"a": 99, "b": 50, "c": 200})
            self.assertEqual((res["pushed"], res["verified"]), (3, 0))   # read-back fake still shows the night's prices
            self.assertEqual(updated, {})


class TestStatusLine(unittest.TestCase):
    def test_levels(self):
        now = datetime.datetime(2026, 12, 22, 9)
        ok = {"ran_at": "2026-12-22T03:20:00", "error": None, "stopped": [], "changes": 5}
        line = nightly_reprice.status_line
        self.assertEqual(line(None, 0)[1], "ok")
        self.assertEqual(line(ok, 0, now)[1], "ok")
        self.assertEqual(line(ok, 2, now)[1], "warn")
        self.assertEqual(line({**ok, "stopped": ["x"]}, 0, now)[1], "alert")
        self.assertEqual(line({"ran_at": ok["ran_at"], "error": "boom", "stopped": []}, 0, now)[1], "alert")
        self.assertIn("cron", line(ok, 0, now + datetime.timedelta(days=2))[0])


class TestAskDecisions(unittest.TestCase):
    def test_choices(self):
        items = [{"product_id": f"p{n}", "name": "Card", "set_code": "SET", "collector_number": "1",
                  "listed_cents": 100, "target_cents": 200} for n in range(5)]

        def decide(*answers):
            it = iter(answers)
            return repricer.ask_decisions(items, lambda prompt, default: next(it))
        self.assertEqual(decide("a"), {f"p{n}": 200 for n in range(5)})
        self.assertEqual(decide("r"), {f"p{n}": None for n in range(5)})
        self.assertEqual(decide("l"), {})
        self.assertEqual(decide("o", "a", "r", "l", "$1.50", "0.01"), {"p0": 200, "p1": None, "p3": 150, "p4": 15})


if __name__ == "__main__":
    unittest.main()
