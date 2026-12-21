"""Unit tests for Pushover notifications and the nightly summary (nothing is sent)."""

import contextlib
import io
import os
import tempfile
import unittest
from unittest import mock

import requests

from station import nightly_reprice
from station import notify
from station import price_reviews

KEYS = {"PUSHOVER_APP_TOKEN": "app-secret", "PUSHOVER_USER_KEY": "user-secret"}
OK = {"ran_at": "2026-12-22T03:20:00", "error": None, "stopped": [], "changes": 1660, "header": ["h"], "report": "r",
      "figures": {"value_change_pct": -0.17}}


def review(name, foil=False):
    return {"name": name, "set_code": "SET", "is_foil": foil, "listed_cents": 807, "target_cents": 494, "reason": "drops over 20%"}


def quiet_send(*args, **post):
    """notify.send with requests.post faked: (result, post mock, stderr)."""
    err = io.StringIO()
    with mock.patch.dict(os.environ, KEYS), mock.patch("requests.post", **post) as p, contextlib.redirect_stderr(err):
        return notify.send(*args), p, err.getvalue()


class TestSend(unittest.TestCase):
    def test_sends_keys_in_the_body_and_cuts_long_text(self):
        ok, post, _ = quiet_send("T", "x" * 2000, notify.QUIET, return_value=mock.Mock(status_code=200))
        data = post.call_args[1]["data"]
        self.assertTrue(ok)
        self.assertEqual((len(data["message"]), data["priority"], data["token"]), (1024, -1, "app-secret"))
        self.assertEqual(post.call_args[0], (notify.API_URL,))

    def test_nothing_sent_without_both_keys(self):
        with mock.patch.dict(os.environ, {**KEYS, "PUSHOVER_USER_KEY": ""}), mock.patch("requests.post") as post:
            self.assertFalse(notify.send("T", "m"))
        post.assert_not_called()

    def test_failures_never_raise_or_show_keys(self):
        refused = mock.Mock(status_code=400, json=lambda: {"errors": ["application token is invalid"]})
        for post in ({"return_value": refused}, {"side_effect": requests.ConnectionError("app-secret")}):
            ok, _, err = quiet_send("T", "m", **post)
            self.assertFalse(ok)
            self.assertIn("Pushover", err)
            self.assertNotIn("secret", err)


class TestSummary(unittest.TestCase):
    def test_normal_night_is_silent(self):
        title, text, priority = nightly_reprice.summary_message(OK, [])
        self.assertEqual(priority, notify.QUIET)
        self.assertIn("1,660 prices would change, listed value -0.17%. Nothing was pushed.", text)
        self.assertIn("0 reviews waiting", text)

    def test_reviews_are_listed_up_to_the_limit(self):
        text = nightly_reprice.summary_message(OK, [review("Foily", True)] + [review(f"C{i}") for i in range(4)])[1]
        self.assertIn("- Foily (SET foil) $8.07 -> $4.94, drops over 20%", text)
        self.assertIn("...and 2 more", text)
        self.assertNotIn("C2", text)

    def test_stopped_and_failed_make_sound(self):
        title, text, priority = nightly_reprice.summary_message({**OK, "stopped": ["only 90% priced"]}, [])
        self.assertEqual((title, priority), ("Nightly repricer STOPPED", notify.NORMAL))
        self.assertIn("Only 90% priced", text)
        self.assertEqual(nightly_reprice.summary_message({"error": "boom", "stopped": []}, []),
                         ("Nightly repricer FAILED", "boom", notify.NORMAL))


class TestNightlyMain(unittest.TestCase):
    def nightly(self, run, pending):
        """Runs main() with the run, queue and Pushover faked; returns the send mock."""
        with tempfile.TemporaryDirectory() as d, mock.patch.dict(os.environ, KEYS), \
             mock.patch.object(nightly_reprice, "STATUS_PATH", os.path.join(d, "status.json")), \
             mock.patch.object(nightly_reprice.manapool_client, "is_configured", return_value=True), \
             mock.patch("sys.argv", ["nightly"]), mock.patch.object(nightly_reprice, "run", **run), \
             mock.patch.object(price_reviews, "list_pending", **pending), \
             mock.patch.object(notify, "send") as send, \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            try:
                nightly_reprice.main()
            except SystemExit as e:
                self.assertEqual(e.code, 1)
            self.assertTrue(os.path.exists(nightly_reprice.STATUS_PATH))
        return send

    def test_success_and_failure_both_notify(self):
        self.assertIn("shadow", self.nightly({"return_value": OK}, {"return_value": []}).call_args[0][0])
        self.assertIn("FAILED", self.nightly({"side_effect": RuntimeError("feed down")}, {}).call_args[0][0])

    def test_notification_problem_does_not_fail_the_run(self):
        self.nightly({"return_value": OK}, {"side_effect": RuntimeError("db")}).assert_not_called()


if __name__ == "__main__":
    unittest.main()
