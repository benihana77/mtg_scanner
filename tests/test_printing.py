"""Unit tests for sending sheets to the printer (lp is never really run)."""

import os
import subprocess
import tempfile
import unittest
from unittest import mock

from station import printing


class TestPrintFile(unittest.TestCase):
    def setUp(self):
        fd, self.path = tempfile.mkstemp(suffix=".pdf")
        os.close(fd)

    def tearDown(self):
        os.remove(self.path)

    def run_print(self, printer="Brother_Test", returncode=0, stdout="", stderr="", lp="/usr/bin/lp"):
        done = subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=stderr)
        with mock.patch.dict(os.environ, {printing.PRINTER_ENV: printer}), \
                mock.patch.object(printing.shutil, "which", return_value=lp), \
                mock.patch.object(printing.subprocess, "run", return_value=done) as run:
            return printing.print_file(self.path), run

    def test_sends_one_sided_to_the_named_printer(self):
        (ok, message), run = self.run_print(stdout="request id is Brother_Test-12 (1 file(s))\n")
        self.assertTrue(ok)
        self.assertIn("Sent to Brother_Test (request id is Brother_Test-12", message)
        cmd = run.call_args[0][0]
        self.assertEqual(cmd[:7], ["/usr/bin/lp", "-d", "Brother_Test", "-o", "sides=one-sided",
                                   "-o", "print-scaling=none"])
        self.assertEqual(cmd[-1], self.path)

    def test_no_printer_set_prints_nothing(self):
        (ok, message), run = self.run_print(printer="")
        self.assertFalse(ok)
        self.assertIn(printing.PRINTER_ENV, message)
        run.assert_not_called()

    def test_lp_failure_is_reported(self):
        (ok, message), _ = self.run_print(returncode=1, stderr="lp: The printer or class does not exist.")
        self.assertFalse(ok)
        self.assertIn("does not exist", message)

    def test_missing_lp_or_file(self):
        (ok, message), run = self.run_print(lp=None)
        self.assertFalse(ok)
        self.assertIn("CUPS", message)
        run.assert_not_called()
        with mock.patch.dict(os.environ, {printing.PRINTER_ENV: "Brother_Test"}):
            ok, message = printing.print_file(self.path + ".gone")
        self.assertFalse(ok)
        self.assertIn("not found", message)


if __name__ == "__main__":
    unittest.main()
