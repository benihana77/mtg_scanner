"""Pure unit tests for the development-database tool's refusals (no database, no Docker)."""

import unittest
from unittest import mock

from station import mode
from tools import dev_db


class TestDevDbRefusals(unittest.TestCase):
    def test_never_targets_the_live_database(self):
        with mock.patch.object(dev_db, "database_exists") as exists, mock.patch("subprocess.Popen") as popen:
            with self.assertRaises(ValueError):
                dev_db.refresh(mode.LIVE_DB_NAME, replace=True)
        exists.assert_not_called()
        popen.assert_not_called()

    def test_existing_copy_needs_replace(self):
        with mock.patch.object(dev_db, "database_exists", return_value=True), \
                mock.patch.object(dev_db, "_connect") as connect, mock.patch("subprocess.Popen") as popen:
            with self.assertRaises(ValueError):
                dev_db.refresh(mode.DEV_DB_NAME)
        connect.assert_not_called()
        popen.assert_not_called()


class TestPiLogin(unittest.TestCase):
    """The Pi's login can open the development copy and nothing else (M3a)."""

    def render(self, stmts):
        # sql.Composed.as_string needs a connection; the identifiers are plain, so join the parts.
        from psycopg2 import sql

        def text(c):
            if isinstance(c, sql.Composed):
                return "".join(text(p) for p in c)
            if isinstance(c, sql.Identifier):
                return '"' + c.strings[0] + '"'
            return c.string
        return [text(s) for s in stmts]

    def test_revokes_every_other_database_and_grants_the_copy(self):
        out = self.render(dev_db.lockdown_statements(["postgres", mode.LIVE_DB_NAME, "template1", mode.DEV_DB_NAME],
                                                     mode.DEV_DB_NAME))
        self.assertIn(f'REVOKE CONNECT ON DATABASE "{mode.LIVE_DB_NAME}" FROM PUBLIC, "{dev_db.PI_ROLE}";', out)
        self.assertIn(f'REVOKE CONNECT ON DATABASE "postgres" FROM PUBLIC, "{dev_db.PI_ROLE}";', out)
        self.assertEqual(out[-1], f'GRANT CONNECT ON DATABASE "{mode.DEV_DB_NAME}" TO "{dev_db.PI_ROLE}";')
        self.assertFalse(any("REVOKE" in s and mode.DEV_DB_NAME in s for s in out))
        self.assertEqual(sum("GRANT" in s for s in out), 1)

    def test_later_tables_are_granted_too(self):
        out = self.render(dev_db.table_statements())
        self.assertTrue(any(s.startswith("ALTER DEFAULT PRIVILEGES") and "ON TABLES" in s for s in out))
        self.assertFalse(any("CREATE" in s or "TRUNCATE" in s for s in out))

    def test_never_grants_the_live_database(self):
        with self.assertRaises(ValueError):
            dev_db.lockdown_statements([mode.LIVE_DB_NAME], mode.LIVE_DB_NAME)

    def test_pi_env_is_dev_only_without_manapool(self):
        env = dev_db.pi_env("192.168.0.159", "secret")
        self.assertIn("MTG_MODE=dev\n", env)
        self.assertIn(f"DB_NAME={mode.DEV_DB_NAME}\n", env)
        self.assertIn(f"DB_USER={dev_db.PI_ROLE}\n", env)
        keys = [line.split("=", 1)[0] for line in env.splitlines() if line and not line.startswith("#")]
        self.assertFalse([k for k in keys if "MANAPOOL" in k or "PUSHOVER" in k])

    def test_refresh_regrants_the_pi_login(self):
        done = mock.Mock(returncode=0, stderr="")
        popen = mock.MagicMock(returncode=0)
        popen.stderr.read.return_value = b""
        with mock.patch.object(dev_db, "database_exists", return_value=False), \
                mock.patch.object(dev_db, "_connect"), mock.patch("subprocess.Popen", return_value=popen), \
                mock.patch("subprocess.run", return_value=done), \
                mock.patch.object(dev_db, "role_exists", return_value=True), \
                mock.patch.object(dev_db, "grant_pi") as grant, mock.patch.object(dev_db, "describe", return_value={}):
            dev_db.refresh(mode.DEV_DB_NAME)
        grant.assert_called_once_with(mode.DEV_DB_NAME)


if __name__ == "__main__":
    unittest.main()
