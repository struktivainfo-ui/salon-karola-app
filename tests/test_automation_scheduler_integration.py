import sqlite3
import tempfile
import unittest
from contextlib import ExitStack, closing
from pathlib import Path
from unittest import mock

from apscheduler.schedulers.background import BackgroundScheduler

import salon_karola_legacy as salon
from automation_safety import release_scheduler_leader


class SchedulerIntegrationTests(unittest.TestCase):
    def test_online_replace_is_blocked_and_backup_includes_wal(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "synthetic.db"
            backups = Path(tmp) / "backups"
            backups.mkdir()
            with closing(sqlite3.connect(db_path)) as writer:
                writer.execute("PRAGMA journal_mode=WAL")
                writer.execute("CREATE TABLE _Customers (_id INTEGER PRIMARY KEY)")
                writer.execute("INSERT INTO _Customers VALUES (1)")
                writer.commit()
                with mock.patch.object(salon, "DB_PATH", db_path), \
                     mock.patch.object(salon, "BACKUP_DIR", backups), \
                     mock.patch.object(salon, "ensure_backup_dir_available", return_value=True):
                    backup = salon.backup_current_database("synthetic")
                    with closing(sqlite3.connect(backup)) as copy:
                        self.assertEqual(copy.execute("PRAGMA integrity_check").fetchone()[0], "ok")
                        self.assertEqual(copy.execute("SELECT COUNT(*) FROM _Customers").fetchone()[0], 1)
                    with self.assertRaisesRegex(RuntimeError, "Online-Ersetzen"):
                        salon.replace_database_from_upload(None)
                self.assertEqual(writer.execute("SELECT COUNT(*) FROM _Customers").fetchone()[0], 1)

    def test_real_apscheduler_registers_once_without_startup_send(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "synthetic_497.db"
            with closing(sqlite3.connect(db_path)) as conn, conn:
                conn.execute("CREATE TABLE app_settings (key TEXT PRIMARY KEY, value TEXT)")
                conn.execute("CREATE TABLE _Customers (_id INTEGER PRIMARY KEY, _name TEXT)")
                conn.executemany("INSERT INTO _Customers VALUES (?,?)",
                                 [(n, "Synthetisch") for n in range(1, 498)])
                conn.execute("INSERT INTO _Customers VALUES (498, '__MANUELLER_TERMIN__')")
            # A new scheduler instance with the same disk simulates a restart/deploy.
            for _ in range(2):
                scheduler = BackgroundScheduler(timezone="Europe/Berlin")
                try:
                    with ExitStack() as stack:
                        stack.enter_context(mock.patch.object(salon, "DB_PATH", db_path))
                        stack.enter_context(mock.patch.object(salon, "scheduler", scheduler))
                        stack.enter_context(mock.patch.object(salon, "ENABLE_SCHEDULER", True))
                        stack.enter_context(mock.patch.object(salon, "SAFE_MODE", False))
                        stack.enter_context(mock.patch.object(salon, "AUTOMATION_SEND_ENABLED", False))
                        stack.enter_context(mock.patch.object(salon, "AUTOMATION_START_DATE", ""))
                        send = stack.enter_context(mock.patch.object(salon, "run_automation_if_due"))
                        salon._ensure_scheduler_started()
                        salon._ensure_scheduler_started()
                        self.assertTrue(scheduler.running)
                        self.assertEqual([job.id for job in scheduler.get_jobs()], ["automation_loop"])
                        status = salon.get_automation_status()
                        self.assertTrue(status["scheduler_running"])
                        self.assertTrue(status["next_run_at"])
                        self.assertFalse(status["sending_permitted"])
                        send.assert_not_called()
                finally:
                    if scheduler.running:
                        scheduler.shutdown(wait=False)
                    release_scheduler_leader()
            with closing(sqlite3.connect(db_path)) as conn, conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM _Customers").fetchone()[0], 498)
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM _Customers WHERE _name<>'__MANUELLER_TERMIN__'"
                ).fetchone()[0], 497)


if __name__ == "__main__":
    unittest.main()
