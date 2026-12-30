"""card_hashes tests: set preparation, skipping unchanged images, loading a set's index.

Runs against the test database (TEST_DB_NAME, default 'mtg_inventory_test'), like the pipeline
tests; images come from drawn cards, so there is no network.
"""

import json
import os
import unittest
from unittest.mock import patch

import psycopg2

from scanner import hashes, images, phash
from station import db, mode
from tests.scanner_cards import drawn_card


def raw_card(sid: str, name: str, number: str, version: str, layout: str = "normal") -> dict:
    """A minimal Scryfall card object with a normal image URL."""
    url = f"https://cards.scryfall.io/normal/front/x/y/{sid}.jpg?{version}"
    if layout == "transform":
        return {"id": sid, "name": name, "layout": layout,
                "card_faces": [{"image_uris": {"normal": url}}, {"image_uris": {"normal": url + "b"}}]}
    return {"id": sid, "name": name, "layout": layout, "image_uris": {"normal": url}}


class TestCardHashes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.saved_db = db.DB_NAME
        test_db = os.getenv("TEST_DB_NAME", "mtg_inventory_test")
        if test_db == cls.saved_db:
            raise RuntimeError("TEST_DB_NAME must differ from DB_NAME.")
        admin = psycopg2.connect(host=db.DB_HOST, port=db.DB_PORT, dbname="postgres", user=db.DB_USER,
                                 password=db.DB_PASS)
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s;", (test_db,))
            if not cur.fetchone():
                cur.execute(f'CREATE DATABASE "{test_db}";')
        admin.close()
        db.DB_NAME = test_db
        cls.patches = [patch.dict(os.environ, {"MTG_MODE": mode.LIVE}),
                       patch.object(mode, "LIVE_DB_NAME", test_db)]
        for p in cls.patches:
            p.start()
        db.init_db()

    @classmethod
    def tearDownClass(cls):
        for p in cls.patches:
            p.stop()
        db.DB_NAME = cls.saved_db

    def setUp(self):
        with db.get_db_cursor() as cur:
            cur.execute("TRUNCATE card_hashes, inventory, price_history, scryfall_cards RESTART IDENTITY CASCADE;")
        self.cards = [("t1", "Alpha", "1", "100", "normal"), ("t2", "Beta", "2", "100", "normal"),
                      ("t3", "Gamma // Delta", "3", "100", "transform"), ("t4", "Spirit", "4", "100", "token"),
                      ("o1", "Other", "1", "100", "normal")]
        for sid, name, num, ver, layout in self.cards:
            self.put_card(sid, name, num, ver, layout, "OTH" if sid.startswith("o") else "TST")
        self.downloads = []

    def put_card(self, sid, name, num, ver, layout, set_code="TST"):
        raw = raw_card(sid, name, num, ver, layout)
        with db.get_db_cursor() as cur:
            cur.execute(
                """INSERT INTO scryfall_cards (scryfall_id, name, set_code, collector_number, layout, raw)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (scryfall_id) DO UPDATE SET raw = EXCLUDED.raw;""",
                (sid, name, set_code, num, layout, json.dumps(raw)))

    def fake_image(self, sid, raw, size="normal", session=None, use_cache=True):
        self.downloads.append((sid, images.image_url(raw, size)))
        if sid == "bad":
            raise images.ImageError("gone")
        return drawn_card(sum(map(ord, sid)))

    def prepare(self, **kw):
        with patch.object(images, "card_image", self.fake_image):
            return hashes.prepare_set("tst", **kw)

    def test_prepare_hashes_front_faces_and_skips_tokens(self):
        r = self.prepare(methods=["phash16-v1", "phash8-v1"])
        self.assertEqual((r.printings, r.hashed, r.unchanged, r.failed), (3, 3, 0, []))
        self.assertEqual(sorted(s for s, _ in self.downloads), ["t1", "t2", "t3"])
        self.assertIn("/front/", dict(self.downloads)["t3"])
        self.assertNotIn("b", dict(self.downloads)["t3"].split("?")[1])
        self.assertEqual(hashes.status("TST"), {"phash16-v1": 3, "phash8-v1": 3})

    def test_second_run_downloads_nothing_and_changed_image_is_redone(self):
        self.prepare()
        self.downloads.clear()
        r = self.prepare()
        self.assertEqual((r.hashed, r.unchanged), (0, 3))
        self.assertEqual(self.downloads, [])
        self.put_card("t2", "Beta", "2", "200", "normal")
        r = self.prepare()
        self.assertEqual((r.hashed, r.unchanged), (1, 2))
        with db.get_db_cursor(commit=False) as cur:
            cur.execute("SELECT image_version FROM card_hashes WHERE scryfall_id = 't2';")
            self.assertEqual(cur.fetchone()["image_version"], "200")
        r = self.prepare(force=True)
        self.assertEqual(r.hashed, 3)

    def test_new_method_is_added_alongside(self):
        self.prepare(methods=["phash16-v1"])
        self.downloads.clear()
        r = self.prepare(methods=["phash16-v1", "phash8-v1"])
        self.assertEqual(r.hashed, 3)
        self.assertEqual(hashes.status("TST"), {"phash16-v1": 3, "phash8-v1": 3})

    def test_load_index_matches_hashes(self):
        self.prepare()
        index = hashes.load_set_index("TST", "phash16-v1")
        self.assertEqual(sorted(index.ids), ["t1", "t2", "t3"])
        q = phash.hash_card(drawn_card(sum(map(ord, "t2"))), "phash16-v1")
        self.assertEqual(index.rank(q, 1)[0].scryfall_id, "t2")
        self.assertEqual(index.names["t3"], "Gamma // Delta")
        self.assertEqual(len(hashes.load_set_index("TST", "phash8-v1")), 0)

    def test_failures_listed_and_unknown_set(self):
        self.put_card("bad", "Broken", "9", "100", "normal")
        r = self.prepare()
        self.assertEqual(len(r.failed), 1)
        self.assertIn("Broken", r.failed[0])
        with self.assertRaises(ValueError):
            hashes.prepare_set("NOPE")
        with self.assertRaises(ValueError):
            hashes.prepare_set("TST", methods=["sha1"])


if __name__ == "__main__":
    unittest.main()
