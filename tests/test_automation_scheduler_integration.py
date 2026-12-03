import sqlite3
import tempfile
import threading
import unittest
from contextlib import ExitStack, closing
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from zoneinfo import ZoneInfo

from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED, EVENT_JOB_MISSED, EVENT_JOB_SUBMITTED
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger

import salon_karola_legacy as salon
from automation_safety import release_scheduler_leader


class SchedulerIntegrationTests(unittest.TestCase):
    def test_execution_event_logs_only_job_metadata(self):
        scheduled = datetime.now(ZoneInfo("Europe/Berlin"))
        for code, name in (
            (EVENT_JOB_EXECUTED, "executed"),
            (EVENT_JOB_ERROR, "error"),
            (EVENT_JOB_MISSED, "missed"),
        ):
            with self.subTest(event=name), mock.patch.object(salon.app.logger, "info") as info:
                salon._automation_scheduler_event(SimpleNamespace(
                    job_id="automation_loop", code=code, scheduled_run_time=scheduled,
                    exception=RuntimeError("kunde@example.invalid"),
                ))
                logged = " ".join(str(part) for part in info.call_args.args)
                self.assertIn(name, logged)
                self.assertNotIn("kunde@example.invalid", logged)

    def test_owner_event_records_next_fire_after_rescheduling_without_mail(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "synthetic.db"
            with closing(sqlite3.connect(db_path)) as conn, conn:
                conn.execute("CREATE TABLE app_settings (key TEXT PRIMARY KEY, value TEXT)")
                conn.execute("CREATE TABLE _Customers (_id INTEGER PRIMARY KEY)")
                conn.execute("INSERT INTO _Customers VALUES (1)")
                conn.execute("CREATE TABLE email_log (id INTEGER PRIMARY KEY)")
            scheduler = BackgroundScheduler(timezone="Europe/Berlin")
            submitted = []
            twice = threading.Event()

            def observe(event):
                if event.job_id == "automation_loop":
                    submitted.append(event.scheduled_run_times[-1])
                    if len(submitted) >= 2:
                        twice.set()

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
                    self.assertEqual(len(scheduler.get_jobs()), 1)
                    self.assertEqual(scheduler.get_job("automation_loop").trigger.interval_length,
                                     15 * 60)
                    scheduler.add_listener(observe, EVENT_JOB_SUBMITTED)
                    # Speed up only the isolated scheduler; production stays at 15 minutes.
                    scheduler.reschedule_job(
                        "automation_loop",
                        trigger=IntervalTrigger(seconds=2, timezone="Europe/Berlin"),
                    )
                    self.assertTrue(twice.wait(8), "two scheduled submissions did not occur")
                    self.assertEqual(len(scheduler.get_jobs()), 1)
                    self.assertGreaterEqual(send.call_count, 2)
                    status = salon.get_automation_status()
                    with closing(sqlite3.connect(db_path)) as conn:
                        stored = conn.execute(
                            "SELECT value FROM app_settings WHERE key=?",
                            ("automation:scheduler_next_run_at",),
                        ).fetchone()[0]
                    self.assertEqual(status["next_run_at"], stored)
                    self.assertEqual(
                        stored,
                        scheduler.get_job("automation_loop").next_run_time.astimezone(
                            ZoneInfo("Europe/Berlin")
                        ).isoformat(timespec="seconds"),
                    )
                    self.assertGreater(datetime.fromisoformat(status["next_run_at"]),
                                       datetime.now(ZoneInfo("Europe/Berlin")))
                    self.assertEqual(status["scheduler_owner_pid"], status["scheduler_view_pid"])
                    self.assertFalse(status["sending_permitted"])
            finally:
                if scheduler.running:
                    scheduler.shutdown(wait=True)
                release_scheduler_leader()
            with closing(sqlite3.connect(db_path)) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM _Customers").fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM email_log").fetchone()[0], 0)

    def test_admin_uses_owner_time_when_local_job_is_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "synthetic.db"
            now = datetime.now(ZoneInfo("Europe/Berlin"))
            future = (now + timedelta(minutes=15)).isoformat(timespec="seconds")
            stale = now - timedelta(minutes=15)
            with closing(sqlite3.connect(db_path)) as conn, conn:
                conn.execute("CREATE TABLE app_settings (key TEXT PRIMARY KEY, value TEXT)")
                conn.executemany("INSERT INTO app_settings VALUES (?,?)", [
                    ("automation:last_run_at", now.replace(tzinfo=None).isoformat(timespec="seconds")),
                    ("automation:scheduler_next_run_at", future),
                    ("automation:scheduler_owner_pid", "4321"),
                ])

            class ForkedWorkerScheduler:
                running = True

                def get_job(self, job_id):
                    if job_id != "automation_loop":
                        raise AssertionError("unexpected scheduler job")
                    return mock.Mock(next_run_time=stale)

            with mock.patch.object(salon, "DB_PATH", db_path), \
                 mock.patch.object(salon, "scheduler", ForkedWorkerScheduler()), \
                 mock.patch.object(salon, "automatic_sending_allowed", return_value=False):
                status = salon.get_automation_status()
            self.assertEqual(status["next_run_at"], future)
            self.assertEqual(status["scheduler_owner_pid"], "4321")
            self.assertNotEqual(status["scheduler_owner_pid"], status["scheduler_view_pid"])
            self.assertTrue(status["scheduler_running"])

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
