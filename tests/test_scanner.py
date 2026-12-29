"""Scanner matching tests on drawn cards: hash, detection, warp, ranking, synthetic frames.

No network and no database (the card_hashes tests are in test_scanner_hashes.py).
"""

import argparse
import os
import shutil
import tempfile
import unittest

import cv2
import numpy as np

from scanner import detect, evaluate, images, match, phash, synth
from tests.scanner_cards import drawn_card

GREEN = synth.MATS["green"]


class TestPhash(unittest.TestCase):
    def test_sizes_and_determinism(self):
        card = drawn_card(1)
        h16 = phash.hash_card(card, "phash16-v1")
        self.assertEqual(len(h16), 32)
        self.assertEqual(len(phash.hash_card(card, "phash8-v1")), 8)
        self.assertEqual(h16, phash.hash_card(card.copy(), "phash16-v1"))

    def test_size_independent(self):
        card = drawn_card(2)
        small = cv2.resize(card, phash.CARD_SIZE, interpolation=cv2.INTER_AREA)
        self.assertLessEqual(phash.distance(phash.phash(card), phash.phash(small)), 6)

    def test_same_card_closer_than_other_cards(self):
        card = drawn_card(3)
        blurred = cv2.GaussianBlur(card, (0, 0), 1.5)
        same = phash.distance(phash.phash(card), phash.phash(blurred))
        others = [phash.distance(phash.phash(card), phash.phash(drawn_card(s))) for s in range(10, 20)]
        self.assertLess(same, min(others) // 3)

    def test_border_change_barely_matters(self):
        # The trim keeps the outer border out of the hash.
        card = drawn_card(4)
        edged = card.copy()
        cv2.rectangle(edged, (0, 0), (card.shape[1] - 1, card.shape[0] - 1), (255, 255, 255), 8)
        self.assertLessEqual(phash.distance(phash.phash(card), phash.phash(edged)), 4)

    def test_unknown_method(self):
        with self.assertRaises(KeyError):
            phash.hash_card(drawn_card(1), "nope")


class TestDetect(unittest.TestCase):
    def test_finds_corners_on_green_and_grey(self):
        for mat in ("green", "grey"):
            for level in synth.LEVELS:
                for k in range(3):
                    with self.subTest(mat=mat, level=level, k=k):
                        frame, truth = synth.make_frame(drawn_card(k), level, synth.frame_seed(mat, level, k), mat)
                        corners = detect.find_card(frame, detect.DetectSettings(synth.MATS[mat]))
                        self.assertIsNotNone(corners)
                        self.assertLess(float(np.abs(corners - truth).max()), 6.0)

    def test_empty_mat_has_no_card(self):
        mat = np.clip(synth.make_mat(np.random.default_rng(0), GREEN), 0, 255).astype(np.uint8)
        self.assertIsNone(detect.find_card(mat, detect.DetectSettings(GREEN)))

    def test_warp_gives_upright_card(self):
        card = drawn_card(5)
        frame, truth = synth.make_frame(card, "mild", 7)
        warped = detect.warp_card(frame, truth)
        self.assertEqual((warped.shape[1], warped.shape[0]), phash.CARD_SIZE)
        self.assertLessEqual(phash.distance(phash.phash(card), phash.phash(warped)), 30)
        flipped = cv2.rotate(warped, cv2.ROTATE_180)
        self.assertGreater(phash.distance(phash.phash(card), phash.phash(flipped)), 60)

    def test_sample_mat_colour(self):
        frame = np.zeros((10, 10, 3), np.uint8)
        frame[:] = (70, 130, 60)
        self.assertEqual(detect.sample_mat_colour(frame), [70, 130, 60])

    def test_settings_from_config(self):
        s = detect.DetectSettings.from_config({"mat": {"colour_bgr": [1, 2, 3]}, "detect": {"detect_width": 640}})
        self.assertEqual((tuple(s.mat_bgr), s.detect_width), ((1, 2, 3), 640))


class TestMatch(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cards = {f"id{i}": drawn_card(100 + i) for i in range(30)}
        ids = list(cls.cards)
        names = {sid: f"Card {i // 2}" for i, sid in enumerate(ids)}  # pairs share a name
        cls.index = match.SetIndex("phash16-v1", ids, [phash.phash(c) for c in cls.cards.values()], names)
        cls.config = {"mat": {"colour_bgr": list(GREEN)},
                      "match": {"candidates": 5, "no_match_distance": 50, "ambiguous_gap": 6}}

    def test_rank_orders_by_distance(self):
        q = phash.phash(self.cards["id7"])
        cands = self.index.rank(q, 5)
        self.assertEqual(cands[0], match.Candidate("id7", 0))
        self.assertEqual([c.distance for c in cands], sorted(c.distance for c in cands))
        self.assertEqual(len(self.index.rank(q, 100)), 30)

    def test_name_gap_skips_same_name(self):
        q = phash.phash(self.cards["id0"])
        cands = self.index.rank(q, 5)
        gap = self.index.name_gap(cands, q)
        others = [d for sid, d in zip(self.index.ids, self.index.distances(q)) if sid not in ("id0", "id1")]
        self.assertEqual(gap, min(others))

    def test_index_checks(self):
        with self.assertRaises(ValueError):
            match.SetIndex("phash16-v1", ["a"], [])
        with self.assertRaises(ValueError):
            match.SetIndex("phash16-v1", ["a", "b"], [b"\0" * 32, b"\0" * 8])
        self.assertEqual(match.SetIndex("phash16-v1", [], []).rank(b"\0" * 32), [])

    def test_frames_match_their_card(self):
        m = match.Matcher(self.index, self.config)
        for i, sid in enumerate(list(self.cards)[:10]):
            frame, _ = synth.make_frame(self.cards[sid], "moderate", synth.frame_seed("m", sid))
            with self.subTest(card=sid):
                r = m.match_frame(frame)
                self.assertEqual(r.candidates[0].scryfall_id, sid)
                self.assertEqual(r.status, match.MATCHED)

    def test_no_card_and_no_match(self):
        m = match.Matcher(self.index, self.config)
        empty = np.clip(synth.make_mat(np.random.default_rng(1), GREEN), 0, 255).astype(np.uint8)
        self.assertEqual(m.match_frame(empty).status, match.NO_CARD)
        stranger, _ = synth.make_frame(drawn_card(999), "mild", 3)
        r = m.match_frame(stranger)
        self.assertEqual(r.status, match.NO_MATCH, r.candidates[:1])


class TestSynth(unittest.TestCase):
    def test_deterministic(self):
        card = drawn_card(1)
        a, qa = synth.make_frame(card, "harsh", 42)
        b, qb = synth.make_frame(card, "harsh", 42)
        self.assertTrue(np.array_equal(a, b) and np.array_equal(qa, qb))
        c, _ = synth.make_frame(card, "harsh", 43)
        self.assertFalse(np.array_equal(a, c))
        self.assertEqual(synth.frame_seed("a", 1), synth.frame_seed("a", 1))

    def test_frame_shape_and_card_inside(self):
        frame, quad = synth.make_frame(drawn_card(1), "harsh", 5)
        self.assertEqual((frame.shape[1], frame.shape[0]), synth.FRAME_SIZE)
        self.assertTrue((quad >= 0).all() and (quad[:, 0] < synth.FRAME_SIZE[0]).all()
                        and (quad[:, 1] < synth.FRAME_SIZE[1]).all())


class TestImages(unittest.TestCase):
    RAW = {"name": "X", "image_uris": {"normal": "https://cards.scryfall.io/normal/front/a/b/ab.jpg?1783923929"}}
    DFC = {"name": "Y", "card_faces": [{"image_uris": {"large": "https://cards.scryfall.io/large/front/c/d/cd.jpg?17"}},
                                       {"image_uris": {"large": "https://cards.scryfall.io/large/back/c/d/cd.jpg?17"}}]}

    def test_urls_and_versions(self):
        self.assertEqual(images.image_version(images.image_url(self.RAW)), "1783923929")
        self.assertIn("/front/", images.image_url(self.DFC, "large"))
        with self.assertRaises(images.ImageError):
            images.image_url(self.RAW, "png")
        p = images.cache_path("ab", images.image_url(self.RAW), "normal")
        self.assertTrue(p.endswith(os.path.join("normal", "ab-1783923929.jpg")))

    def test_cache_used(self):
        tmp = tempfile.mkdtemp()
        try:
            ok, buf = cv2.imencode(".jpg", drawn_card(1))
            calls = []

            def fake_fetch(url, session=None):
                calls.append(url)
                return buf.tobytes()

            orig_dir, orig_fetch = images.CACHE_DIR, images.fetch
            images.CACHE_DIR, images.fetch = tmp, fake_fetch
            try:
                a = images.card_image("ab", self.RAW)
                b = images.card_image("ab", self.RAW)
            finally:
                images.CACHE_DIR, images.fetch = orig_dir, orig_fetch
            self.assertEqual(len(calls), 1)
            self.assertTrue(np.array_equal(a, b))
        finally:
            shutil.rmtree(tmp)


class TestEvaluate(unittest.TestCase):
    def test_groups_and_twins(self):
        self.assertEqual(evaluate.group_of({"layout": "transform"}), "double-faced")
        self.assertEqual(evaluate.group_of({"frame_effects": ["legendary", "extendedart"]}), "extended art")
        self.assertEqual(evaluate.group_of({"frame_effects": ["showcase"]}), "showcase")
        self.assertEqual(evaluate.group_of({"border_color": "borderless"}), "borderless")
        self.assertEqual(evaluate.group_of({}), "regular")
        raws = {"a": {"id": "a", "illustration_id": "i1", "border_color": "black", "frame": "2015"},
                "b": {"id": "b", "illustration_id": "i1", "border_color": "black", "frame": "2015"},
                "c": {"id": "c", "illustration_id": "i1", "border_color": "black", "frame": "2015",
                      "frame_effects": ["extendedart"]}}
        ps = [evaluate.Printing(k, k, k, "regular") for k in raws]
        groups = evaluate.mark_twins(ps, raws)
        self.assertEqual([p.twin for p in ps], [True, True, False])
        self.assertEqual(sorted(groups["a"]), ["a", "b"])

    def test_run_and_report(self):
        tmp = tempfile.mkdtemp()
        try:
            paths, ids, hashes, names = {}, [], [], {}
            for i in range(12):
                sid = f"c{i}"
                card = drawn_card(200 + i)
                paths[sid] = os.path.join(tmp, f"{sid}.jpg")
                cv2.imwrite(paths[sid], card)
                ids.append(sid)
                names[sid] = sid
                hashes.append(phash.phash(cv2.resize(card, phash.CARD_SIZE, interpolation=cv2.INTER_AREA)))
            paths["off"] = os.path.join(tmp, "off.jpg")
            cv2.imwrite(paths["off"], drawn_card(999))
            evaluate._init_worker({"phash16-v1": (ids, hashes, names)}, paths)
            results = []
            for sid in ids:
                results += evaluate.run_frame((sid, "green", "mild", 0, True, synth.frame_seed(sid), ""))
            results += evaluate.run_frame(("off", "green", "moderate", 0, False, 1, ""))
            self.assertTrue(all(r.rank == 1 for r in results if r.in_set))
            printings = {sid: evaluate.Printing(sid, sid, str(i), "regular") for i, sid in enumerate(ids)}
            args = argparse.Namespace(seed=1, frames=1, mats=["green"], levels=["mild"])
            text, passed = evaluate.report("TST", printings, {}, results, 1.0, args)
            self.assertTrue(passed, text)
            self.assertIn("PASS", text)
            self.assertIn("suggested no_match_distance", text)
        finally:
            shutil.rmtree(tmp)


if __name__ == "__main__":
    unittest.main()
