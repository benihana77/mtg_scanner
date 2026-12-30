"""Tests for the M2 station: fake camera, still detector, shelf order, session, confirm log and
the web app played end to end on a fake deck of drawn cards (no database, no network)."""

import json
import os
import shutil
import tempfile
import unittest

import cv2
import numpy as np

from scanner import camera, confirm_log, detect, fakedeck, load_config, phash, shelf, still
from scanner.match import SetIndex
from scanner.session import ASIDE, CLOSED, CONFIRM, NOT_SOLD, REVIEWED, Session, SessionError, open_session
from tests.scanner_cards import drawn_card

SMALL = (1152, 648)   # frame size for tests: detection runs at full size, decks build quickly


def fake_printings(n):
    """Printings and catalog of a made-up set: every card non-foil, even cards also foil."""
    names = ["Acrobat", "Banner", "Cinder", "Dusk Guard", "Éclair", "Fable", "Gale", "Harbor",
             "Ivy", "Jolt", "Kite", "Lumen"]
    printings, catalog = {}, {}
    for i in range(n):
        sid = f"sid-{i:02d}"
        printings[sid] = {"name": names[i % len(names)], "number": str(10 + i), "image": ""}
        for fin in ("NF", "FO") if i % 2 == 0 else ("NF",):
            catalog[f"{sid}|{fin}"] = {
                "product_type": "mtg_single", "product_id": f"p{i}{fin}", "name": printings[sid]["name"],
                "set": "TST", "number": str(10 + i), "language": "EN", "finish": fin, "condition": "NM",
                "market_low": "", "market_price": "", "market_price_foil": "",
                "price": f"{1 + i}.{'50' if fin == 'FO' else '00'}", "quantity": "0"}
    return printings, catalog


class TempDirTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="station_test_")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)


class FileCameraTest(TempDirTest):
    def test_plain_folder_plays_in_name_order(self):
        for i in (2, 1, 3):
            cv2.imwrite(os.path.join(self.tmp, f"f{i}.png"), np.full((10, 10, 3), i * 40, np.uint8))
        cam = camera.FileCamera(self.tmp, realtime=False)
        values = []
        while (fr := cam.read()) is not None:
            values.append(int(fr.image[0, 0, 0]))
        self.assertEqual(values, [40, 80, 120])

    def test_open_camera_rejects_unknown(self):
        with self.assertRaises(ValueError):
            camera.open_camera("webcam")


class StillDetectorTest(unittest.TestCase):
    def det(self, corners, fg=0.2):
        return detect.Detection(None if corners is None else np.array(corners, np.float32), fg, 1.0)

    def test_settles_once_and_rearms_after_empty(self):
        sd = still.StillDetector()
        quad = [[100, 100], [200, 100], [200, 240], [100, 240]]
        phases = [sd.update(self.det(quad)) for _ in range(5)]
        self.assertEqual(phases, [still.MOVING, still.MOVING, still.SETTLED, still.WAITING, still.WAITING])
        for _ in range(3):
            sd.update(self.det(None, fg=0.0))
        self.assertEqual(sd.phase, still.EMPTY)
        self.assertEqual([sd.update(self.det(quad)) for _ in range(3)][-1], still.SETTLED)

    def test_hand_and_motion_neither_trigger_nor_rearm(self):
        sd = still.StillDetector()
        quad = np.array([[100, 100], [200, 100], [200, 240], [100, 240]], np.float32)
        for _ in range(3):
            sd.update(self.det(quad))
        self.assertFalse(sd.armed)
        sd.update(self.det(None, fg=0.3))                    # hand: not empty
        for k in range(4):
            sd.update(self.det(quad + 10 * k))               # moving
        self.assertFalse(sd.armed)
        self.assertNotEqual(sd.phase, still.SETTLED)

    def test_held_until_ready(self):
        sd = still.StillDetector()
        quad = [[100, 100], [200, 100], [200, 240], [100, 240]]
        phases = [sd.update(self.det(quad), ready=False) for _ in range(4)]
        self.assertEqual(phases[-1], still.HELD)
        self.assertEqual(sd.update(self.det(quad), ready=True), still.SETTLED)

    def test_fake_deck_settles_once_per_card(self):
        tmp = tempfile.mkdtemp()
        try:
            cards = [fakedeck.DeckCard(drawn_card(s), {"n": s}, hand=(s == 1)) for s in range(3)]
            fakedeck.build_deck(tmp, cards, seed=2, level="moderate", size=SMALL)
            cam = camera.FileCamera(tmp, realtime=False)
            settings = detect.DetectSettings.from_config(load_config())
            sd = still.StillDetector()
            settled = []
            while (fr := cam.read()) is not None:
                if sd.update(detect.analyse(fr.image, settings)) == still.SETTLED:
                    settled.append((fr.info["card"], fr.info["phase"]))
            self.assertEqual(settled, [(0, "still"), (1, "still"), (2, "still")])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class ShelfTest(unittest.TestCase):
    def items(self, specs):
        return [shelf.Item(i + 1, shelf.shelf_key(n, num, f), f"{n} #{num}") for i, (n, num, f) in enumerate(specs)]

    def test_in_order_has_no_flags(self):
        items = self.items([("Acrobat", "1", "FO"), ("Acrobat", "1", "NF"), ("Éclair", "3", "NF"),
                            ("eclair", "300", "NF"), ("Fable", "2", "NF")])
        self.assertEqual(shelf.check(items), [])

    def test_flags_only_the_moved_card(self):
        items = self.items([("Acrobat", "1", "NF"), ("Jolt", "9", "NF"), ("Banner", "2", "NF"),
                            ("Cinder", "3", "NF"), ("Dusk", "4", "NF")])
        flags = shelf.check(items)
        self.assertEqual([f.entry_id for f in flags], [2])
        self.assertIn("goes last, after Dusk #4", flags[0].message)

    def test_copy_away_from_its_others(self):
        items = self.items([("Acrobat", "1", "NF"), ("Banner", "2", "NF"), ("Banner", "2", "NF"),
                            ("Cinder", "3", "NF"), ("Dusk", "4", "NF"), ("Banner", "2", "NF")])
        flags = shelf.check(items)
        self.assertEqual(len(flags), 1)
        self.assertIn("other copies of Banner", flags[0].message)

    def test_between_message(self):
        items = self.items([("Acrobat", "1", "NF"), ("Cinder", "3", "NF"), ("Dusk", "4", "NF"),
                            ("Banner", "2", "NF"), ("Fable", "5", "NF")])
        self.assertIn("between Acrobat #1 and Cinder #3", shelf.check(items)[0].message)

    def test_confirm_warning(self):
        a, b = self.items([("Banner", "2", "NF"), ("Acrobat", "1", "NF")])
        self.assertIsNone(shelf.confirm_warning(None, a))
        self.assertIn("belongs before Banner", shelf.confirm_warning(a, b))
        nf, fo = self.items([("Banner", "2", "NF"), ("Banner", "2", "FO")])
        self.assertIn("foil goes before", shelf.confirm_warning(nf, fo))
        self.assertIsNone(shelf.confirm_warning(fo, nf))


class SessionTest(TempDirTest):
    def make(self):
        printings, catalog = fake_printings(6)
        return Session.create("tst", printings, catalog, self.tmp)

    def test_confirm_quantity_foil_and_totals(self):
        s = self.make()
        self.assertTrue(s.set_pending("matched", [("sid-02", 8), ("sid-03", 40)], 30, frame=7))
        self.assertFalse(s.set_pending("matched", [("sid-04", 8)]))       # one pending at a time
        s.digit("1"); s.digit("2"); s.backspace(); s.digit("3")
        self.assertEqual(s.quantity(), 13)
        s.toggle_foil()
        res = s.confirm()
        e = res["entry"]
        self.assertEqual((e["scryfall_id"], e["finish"], e["quantity"], e["rank"], e["distance"]),
                         ("sid-02", "FO", 13, 1, 8))
        self.assertEqual(res["event"]["action"], "confirm")
        self.assertIsNone(s.pending)
        self.assertEqual(s.quantity(), 1)
        self.assertEqual(s.totals(), {"copies": 13, "distinct": 1, "value_cents": 13 * 350, "aside": 0})
        s.digit("9"); s.digit("9")
        self.assertFalse(s.digit("1")["ok"])                                # 99 is the limit
        self.assertEqual(s.quantity(), 99)

    def test_not_sold_in_finish_is_set_aside(self):
        s = self.make()
        s.set_pending("matched", [("sid-01", 5)])
        s.toggle_foil()                                    # sid-01 has no foil product
        res = s.confirm()
        self.assertEqual((res["entry"]["kind"], res["entry"]["reason"]), (ASIDE, NOT_SOLD))
        self.assertEqual(s.totals()["aside"], 1)

    def test_no_match_needs_step_or_aside(self):
        s = self.make()
        s.set_pending("no_match", [("sid-04", 70), ("sid-05", 72)])
        self.assertFalse(s.confirm()["ok"])
        s.next_candidate()
        self.assertEqual(s.confirm()["entry"]["scryfall_id"], "sid-05")
        s.set_pending("no_match", [("sid-04", 70)])
        res = s.aside()
        self.assertEqual((res["entry"]["reason"], res["entry"]["scryfall_id"]), ("no_match", None))

    def test_undo_cancel_and_pick(self):
        s = self.make()
        s.set_pending("matched", [("sid-00", 5)]); s.confirm()
        s.set_pending("matched", [("sid-01", 5)]); s.confirm()
        self.assertEqual(s.undo()["entry"]["scryfall_id"], "sid-01")
        self.assertEqual(s.undo()["entry"]["scryfall_id"], "sid-00")
        self.assertFalse(s.undo()["ok"])
        s.set_pending("ambiguous", [("sid-03", 9)])
        self.assertTrue(s.cancel()["ok"])
        self.assertIsNone(s.pending)
        res = s.pick("sid-04")
        self.assertTrue(res["entry"]["search"])
        self.assertIsNone(res["entry"]["rank"])
        self.assertFalse(s.pick("sid-01", "FO")["ok"])

    def test_confirm_warns_out_of_order(self):
        s = self.make()
        s.set_pending("matched", [("sid-03", 5)]); s.confirm()        # Dusk Guard
        s.set_pending("matched", [("sid-01", 5)])                     # Banner
        self.assertIn("belongs before Dusk Guard", s.confirm()["message"])
        self.assertEqual([f.entry_id for f in s.shelf_flags()], [1])

    def test_review_edits_prices_and_finish(self):
        s = self.make()
        s.set_pending("matched", [("sid-00", 5)]); s.digit("2"); s.confirm()
        s.set_pending("matched", [("sid-02", 5)]); s.confirm()
        s.set_pending("matched", [("sid-00", 5)]); s.confirm()
        s.edit_entry(2, finish="FO", quantity=3)
        with self.assertRaises(SessionError):
            s.edit_entry(1, scryfall_id="sid-01", finish="FO")
        s.set_price("sid-00", "NF", 125)
        changed = s.refresh_prices({k: dict(v, price="9.99") for k, v in s.data["catalog"].items()})
        self.assertEqual(s.row("sid-00", "NF")["price"], "1.25")      # hand-edited price kept
        self.assertEqual(s.row("sid-02", "FO")["price"], "9.99")
        self.assertEqual(changed, len(s.data["catalog"]) - 1)
        rows = s.sheet_rows()
        self.assertEqual([(r["product_id"], r["quantity"]) for r in rows], [("p0NF", "3"), ("p2FO", "3")])
        s.remove_entry(3)
        with self.assertRaises(SessionError):
            s.finish_session(self.tmp)
        s.mark_reviewed()
        self.assertEqual(s.state, REVIEWED)
        path = s.finish_session(os.path.join(self.tmp, "intake"))
        self.assertTrue(os.path.basename(path).startswith("intake_TST_station_"))
        with open(path, encoding="utf-8") as f:
            text = f.read()
        self.assertIn("p0NF", text)
        self.assertEqual(s.state, CLOSED)
        with self.assertRaises(SessionError):
            s.undo()

    def test_saved_and_reopened(self):
        s = self.make()
        s.set_pending("matched", [("sid-00", 5)]); s.confirm(); s.save()
        again = open_session(self.tmp)
        self.assertEqual(again.id, s.id)
        self.assertEqual(len(again.entries), 1)
        again.close_unlisted(); again.save()
        self.assertIsNone(open_session(self.tmp))


class ConfirmLogTest(TempDirTest):
    def test_append_and_images(self):
        log = confirm_log.ConfirmLog(self.tmp)
        log.append({"action": "confirm", "id": 1})
        paths = log.save_images("S1", 42, np.zeros((680, 488, 3), np.uint8), np.zeros((1296, 2304, 3), np.uint8))
        self.assertEqual(log.read()[0]["action"], "confirm")
        frame = cv2.imread(os.path.join(self.tmp, paths["frame"]))
        self.assertEqual(frame.shape[1], 1152)
        self.assertTrue(os.path.exists(os.path.join(self.tmp, paths["crop"])))


class KeyMapTest(unittest.TestCase):
    def test_overrides_and_removal(self):
        from scanner.station import key_map
        keys = key_map({"keys": {"NumpadAdd": "next", "Tab": "none"}})
        self.assertEqual(keys["NumpadAdd"], "next")
        self.assertNotIn("Tab", keys)
        self.assertEqual(keys["Numpad7"], "digit:7")
        self.assertEqual(key_map(load_config())["Escape"], "cancel")


class StationEndToEndTest(TempDirTest):
    """Plays a fake deck of drawn cards through the web app, pressing the keys deck.json asks for."""

    N = 6

    def setUp(self):
        super().setUp()
        from fastapi.testclient import TestClient
        from scanner.station import Station, create_app

        self.printings, self.catalog = fake_printings(self.N)
        ids = sorted(self.printings)
        imgs = {sid: drawn_card(i + 100) for i, sid in enumerate(ids)}
        self.index = SetIndex("phash16-v1", ids, [phash.hash_card(phash.normalize(imgs[s]), "phash16-v1") for s in ids],
                              {s: self.printings[s]["name"] for s in ids})
        # Scanning order: in shelf order except one card placed early; one stack of 3; one foil;
        # a stranger card (not in the set) that is set aside.
        order = [("sid-00", 1, False), ("sid-04", 1, False), ("sid-01", 3, False), ("sid-02", 1, True),
                 ("stranger", 1, False), ("sid-03", 1, False), ("sid-05", 1, False)]
        cards = []
        for sid, qty, foil in order:
            img = imgs.get(sid, drawn_card(999))
            cards.append(fakedeck.DeckCard(img, {"scryfall_id": sid}, qty, foil, hand=(sid == "sid-03")))
        self.deck_dir = os.path.join(self.tmp, "deck")
        fakedeck.build_deck(self.deck_dir, cards, seed=5, level="mild", size=SMALL)
        cam = camera.FileCamera(self.deck_dir, realtime=False)
        self.station = Station(
            cam, config=load_config(), sessions_dir=os.path.join(self.tmp, "sessions"),
            log_dir=os.path.join(self.tmp, "scanner"), intake_dir=os.path.join(self.tmp, "intake"),
            catalog_builder=lambda code: {"printings": self.printings, "catalog": self.catalog},
            index_loader=lambda code, method: self.index)
        self.client = TestClient(create_app(self.station, run_worker=False))

    def test_scan_review_finish(self):
        c = self.client
        self.assertEqual(c.post("/api/session", json={"set_code": "tst"}).status_code, 200)
        for _ in range(100):
            if self.station.session is not None:
                break
            import time
            time.sleep(0.02)
        self.assertIsNotNone(self.station.session)
        with open(os.path.join(self.deck_dir, "deck.json"), encoding="utf-8") as f:
            deck = json.load(f)
        expected = {i: card for i, card in enumerate(deck["cards"])}
        seen = []
        with c.websocket_connect("/ws") as ws:
            first = ws.receive_json()
            self.assertEqual(first["session"]["set_code"], "TST")
            while self.station.step():
                p = self.station.session.pending
                if not p:
                    continue
                card = expected[len(seen)]
                seen.append(card["scryfall_id"])
                if card["scryfall_id"] == "stranger":
                    self.assertEqual(p["status"], "no_match")
                    c.post("/api/action", json={"action": "confirm"})   # does nothing on no match
                    self.assertIsNotNone(self.station.session.pending)
                    c.post("/api/action", json={"action": "aside"})
                    continue
                self.assertEqual(p["candidates"][0]["scryfall_id"], card["scryfall_id"])
                for d in str(card["quantity"]) if card["quantity"] > 1 else "":
                    c.post("/api/action", json={"action": f"digit:{d}"})
                if card["foil"]:
                    c.post("/api/action", json={"action": "foil"})
                ws.send_json({"action": "confirm"})
                for _ in range(100):                                   # the WebSocket applies it
                    if self.station.session.pending is None:
                        break
                    import time
                    time.sleep(0.01)
                self.assertIsNone(self.station.session.pending)
        self.assertEqual(seen, [cd["scryfall_id"] for cd in deck["cards"]])

        # Speed test (M3a): every match was timed, and the page can add what it measured.
        timings = c.get("/api/timings").json()
        for step in ("detect", "preview", "warp", "hash_rank", "settle_to_match"):
            self.assertIn(step, timings["steps"])
        self.assertEqual(timings["steps"]["warp"]["n"], len(seen))
        self.assertEqual(c.post("/api/timings", json={"step": "page_show", "ms": 120}).status_code, 200)
        self.assertEqual(c.get("/api/timings").json()["steps"]["page_show"]["median_ms"], 120.0)
        self.assertEqual(c.post("/api/timings", json={"step": "detect", "ms": 1}).status_code, 400)
        self.assertEqual(c.post("/api/timings", json={"step": "page_show", "ms": "x"}).status_code, 400)

        # The offline benchmark plays the same deck and finds every card.
        from scanner import bench
        result = bench.run(self.deck_dir, "TST", index=self.index)
        self.assertEqual(result["frames"], len(deck["frames"]))
        self.assertEqual(result["steps"]["warp"]["n"], len(deck["cards"]))
        self.assertIsNotNone(result["estimate"])
        self.assertIn("Settle to match", bench.report(result))

        state = c.get("/api/state").json()
        self.assertEqual(state["session"]["totals"]["copies"], 1 + 1 + 3 + 1 + 1 + 1)
        self.assertEqual(state["session"]["totals"]["aside"], 1)
        review = c.get("/api/review").json()
        flagged = [e["scryfall_id"] for e in review["confirmed"] if e["flag"]]
        self.assertEqual(flagged, ["sid-04"])
        foil = [e for e in review["confirmed"] if e["finish"] == "FO"]
        self.assertEqual([e["scryfall_id"] for e in foil], ["sid-02"])

        # Undo the last card, search and pick it instead.
        c.post("/api/action", json={"action": "undo"})
        results = c.get("/api/search", params={"q": "15"}).json()
        self.assertEqual([r["scryfall_id"] for r in results], ["sid-05"])
        self.assertTrue(c.post("/api/pick", json={"scryfall_id": "sid-05"}).json()["ok"])

        # Log: one line per confirm, aside, undo; crops saved for camera confirms.
        events = self.station.log.read()
        self.assertEqual([e["action"] for e in events].count("undo"), 1)
        camera_confirms = [e for e in events if e["action"] == "confirm" and not e["search"]]
        self.assertEqual(len(camera_confirms), 6)
        self.assertTrue(all(e.get("crop") and e["rank"] == 1 for e in camera_confirms))
        self.assertTrue(any(e["search"] for e in events))

        # Review: fix the stack's quantity, mark reviewed, finish.
        entry = next(e for e in review["confirmed"] if e["scryfall_id"] == "sid-01")
        r = c.post(f"/api/entry/{entry['id']}", json={"quantity": 4, "price_cents": 222}).json()
        self.assertEqual(next(e for e in r["confirmed"] if e["id"] == entry["id"])["price_cents"], 222)
        self.assertEqual(c.post("/api/finish").status_code, 409)       # not reviewed yet
        c.post("/api/review/done")
        sheet = c.post("/api/finish").json()["sheet"]
        with open(sheet, encoding="utf-8") as f:
            rows = {line.split(",")[1]: line.split(",") for line in f.read().splitlines()[1:]}
        self.assertEqual(rows["p1NF"][-1], "4")
        self.assertEqual(rows["p1NF"][-2], "2.22")
        self.assertEqual(rows["p2FO"][-1], "1")
        self.assertEqual(c.get("/api/state").json()["session"]["state"], "closed")

    def test_held_card_waits_for_pending(self):
        c = self.client
        self.station.start_session("TST")
        while self.station.session.pending is None:
            self.station.step()
        # Do not confirm: the next card must wait, then be matched once the first is discarded.
        held = False
        while self.station.step():
            if self.station.phase == still.HELD:
                held = True
                break
        self.assertTrue(held)
        self.assertTrue(c.get("/api/state").json()["session"]["held"])
        first = self.station.session.pending["candidates"][0]["scryfall_id"]
        c.post("/api/action", json={"action": "cancel"})
        self.station.step()
        self.assertNotEqual(self.station.session.pending["candidates"][0]["scryfall_id"], first)

    def test_index_page_and_static(self):
        self.assertIn("Scanning station", self.client.get("/").text)
        self.assertEqual(self.client.get("/static/app.js").status_code, 200)


if __name__ == "__main__":
    unittest.main()
