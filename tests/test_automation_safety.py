import ast
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path

from automation_safety import (
    acquire_scheduler_leader,
    birthday_candidates,
    finish_delivery,
    local_wall_now,
    release_scheduler_leader,
    reminder_due,
    recipient_day_key,
    reserve_delivery,
    sending_allowed,
)


class AutomationSafetyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "synthetic.db"
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.executescript("""
                CREATE TABLE _Customers (_id INTEGER PRIMARY KEY, _name TEXT,
                  _mail TEXT, _birthdate TEXT);
                CREATE TABLE app_settings (key TEXT PRIMARY KEY, value TEXT);
                CREATE TABLE email_log (id INTEGER PRIMARY KEY, customer_id INTEGER,
                  email_type TEXT, subject TEXT, body TEXT, recipient TEXT,
                  sent_at TEXT, status TEXT, error_message TEXT);
                CREATE TABLE appointments (id INTEGER PRIMARY KEY,
                  reminder_sent_at TEXT);
                INSERT INTO _Customers VALUES (1,'Muster','kunde@example.invalid','2000-11-30');
                INSERT INTO _Customers VALUES (2,'Muster','kunde2@example.invalid','2000-12-01');
                INSERT INTO _Customers VALUES (3,'Muster','kunde3@example.invalid','2000-12-31');
                INSERT INTO _Customers VALUES (4,'Muster','kunde4@example.invalid','2000-01-01');
                INSERT INTO _Customers VALUES (5,'__MANUELLER_TERMIN__','x@example.invalid','2000-12-01');
                INSERT INTO appointments VALUES (7,NULL);
            """)
            self.original_customers = conn.execute(
                "SELECT * FROM _Customers ORDER BY _id").fetchall()

    def tearDown(self):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            self.assertEqual(conn.execute("SELECT * FROM _Customers ORDER BY _id").fetchall(),
                             self.original_customers)

    def test_calendar_boundaries_only_select_current_day(self):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            values = [([r[0] for r in birthday_candidates(conn, day)])
                      for day in (date(2026, 11, 30), date(2026, 12, 1),
                                  date(2026, 12, 31), date(2027, 1, 1))]
        self.assertEqual(values, [[1], [2], [3], [4]])

    def test_berlin_timezone_and_cutover_fail_closed(self):
        before_midnight = datetime(2026, 11, 30, 22, 30, tzinfo=timezone.utc)
        after_midnight = datetime(2026, 11, 30, 23, 30, tzinfo=timezone.utc)
        self.assertEqual(local_wall_now(instant=before_midnight).date(), date(2026, 11, 30))
        self.assertEqual(local_wall_now(instant=after_midnight).date(), date(2026, 12, 1))
        self.assertFalse(sending_allowed(False, "2026-12-03", date(2026, 12, 3)))
        self.assertFalse(sending_allowed(True, "", date(2026, 12, 3)))
        self.assertFalse(sending_allowed(True, "2026-12-03", date(2026, 12, 2)))
        self.assertTrue(sending_allowed(True, "2026-12-03", date(2026, 12, 3)))

    def test_reminder_due_at_month_and_year_boundaries(self):
        self.assertTrue(reminder_due("2026-12-01T10:00", 24, "geplant",
                                     datetime(2026, 11, 30, 10, 1)))
        self.assertTrue(reminder_due("2027-01-01T10:00", 24, "geplant",
                                     datetime(2026, 12, 31, 10, 1)))
        self.assertFalse(reminder_due("2027-01-01T10:00", 24, "storniert",
                                      datetime(2026, 12, 31, 10, 1)))
        self.assertFalse(reminder_due("2026-11-30T10:00", 24, "geplant",
                                      datetime(2026, 12, 1, 10, 1)))
        self.assertTrue(reminder_due("2026-12-01T09:00:00+00:00", 24, "geplant",
                                     datetime(2026, 11, 30, 10, 1)))

    def test_birthday_claim_survives_restart_and_failure(self):
        at = datetime(2026, 12, 2, 9)
        key = "birthday:1:2026"
        claim = reserve_delivery(self.path, key, 1, "birthday", "kunde@example.invalid",
                                 "Geburtstag", "Hallo", at)
        self.assertIsInstance(claim, int)
        self.assertIsNone(reserve_delivery(self.path, key, 1, "birthday",
                                           "kunde@example.invalid", "Geburtstag", "Hallo", at))
        finish_delivery(self.path, key, claim, False, at, error="SMTPServerDisconnected")
        self.assertIsNone(reserve_delivery(self.path, key, 1, "birthday",
                                           "kunde@example.invalid", "Geburtstag", "Hallo", at))
        with closing(sqlite3.connect(self.path)) as conn, conn:
            self.assertEqual(conn.execute("SELECT status,error_message FROM email_log").fetchone(),
                             ("error", "SMTPServerDisconnected"))
            self.assertEqual(conn.execute("SELECT value FROM app_settings WHERE key=?", (key,))
                             .fetchone()[0][:10], "uncertain:")
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM _Customers").fetchone()[0], 5)

    def test_crash_after_reservation_never_retries_uncertain_delivery(self):
        child = (
            "import sys; from datetime import datetime; "
            "from automation_safety import reserve_delivery; "
            "print(reserve_delivery(sys.argv[1], 'birthday:1:2026', 1, 'birthday', "
            "'kunde@example.invalid', 'Geburtstag', 'Hallo', datetime(2026, 12, 2, 9)))"
        )
        completed = subprocess.run([sys.executable, "-c", child, str(self.path)],
                                   check=True, capture_output=True, text=True)
        self.assertTrue(completed.stdout.strip().isdigit())
        self.assertIsNone(reserve_delivery(self.path, "birthday:1:2026", 1, "birthday",
                                           "kunde@example.invalid", "Geburtstag", "Hallo",
                                           datetime(2026, 12, 2, 10)))
        with closing(sqlite3.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM email_log").fetchone()[0],
                             "pending")
            self.assertTrue(conn.execute(
                "SELECT value FROM app_settings WHERE key='birthday:1:2026'"
            ).fetchone()[0].startswith("reserved:"))

    def test_success_and_legacy_history_prevent_repeat(self):
        at = datetime(2026, 12, 2, 9)
        key = "birthday:2:2026"
        claim = reserve_delivery(self.path, key, 2, "birthday", "kunde2@example.invalid",
                                 "Geburtstag", "Hallo", at)
        finish_delivery(self.path, key, claim, True, at)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("DELETE FROM app_settings WHERE key=?", (key,))
        self.assertIsNone(reserve_delivery(self.path, key, 2, "birthday",
                                           "kunde2@example.invalid", "Geburtstag", "Hallo", at))

    def test_two_workers_cannot_reserve_the_same_birthday(self):
        barrier = threading.Barrier(2)
        results = []

        def claim():
            barrier.wait()
            results.append(reserve_delivery(self.path, "birthday:1:2026", 1,
                                            "birthday", "kunde@example.invalid",
                                            "Geburtstag", "Hallo", datetime(2026, 12, 2, 9)))

        workers = [threading.Thread(target=claim) for _ in range(2)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())
        self.assertEqual(len([value for value in results if value is not None]), 1)
        self.assertEqual(len([value for value in results if value is None]), 1)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM email_log").fetchone()[0], 1)

    def test_same_recipient_day_blocks_a_second_appointment(self):
        at = datetime(2026, 12, 2, 9)
        group = recipient_day_key("appointment_email", "KUNDE@example.invalid", at.date())
        self.assertEqual(group, recipient_day_key("appointment_email", "kunde@example.invalid",
                                                   at.date()))
        first = reserve_delivery(self.path, "appointment:7", 1, "appointment_email",
                                 "kunde@example.invalid", "Erinnerung", "Morgen", at,
                                 group_key=group)
        self.assertIsInstance(first, int)
        self.assertIsNone(reserve_delivery(self.path, "appointment:8", 1,
                                           "appointment_email", "kunde@example.invalid",
                                           "Anderer Termin", "Morgen", at, group_key=group))

    def test_appointment_claim_and_marker_commit_together(self):
        at = datetime(2026, 12, 2, 9)
        key = "appointment:7"
        claim = reserve_delivery(self.path, key, 1, "appointment_email",
                                 "kunde@example.invalid", "Erinnerung", "Morgen", at)
        finish_delivery(self.path, key, claim, True, at, appointment_id=7)
        with closing(sqlite3.connect(self.path)) as conn, conn:
            self.assertEqual(conn.execute("SELECT reminder_sent_at FROM appointments WHERE id=7")
                             .fetchone()[0], "2026-12-02T09:00:00")
            self.assertEqual(conn.execute("SELECT status FROM email_log").fetchone()[0], "sent")
        self.assertIsNone(reserve_delivery(self.path, key, 1, "appointment_email",
                                           "kunde@example.invalid", "Erinnerung", "Morgen", at))

    def test_only_one_scheduler_process_holds_lock(self):
        self.assertTrue(acquire_scheduler_leader(self.tmp.name))
        self.addCleanup(release_scheduler_leader)
        child = ("import sys; from automation_safety import acquire_scheduler_leader; "
                 "print(acquire_scheduler_leader(sys.argv[1]))")
        cmd = [sys.executable, "-c", child, self.tmp.name]
        other = subprocess.run(cmd, check=True, capture_output=True, text=True)
        self.assertEqual(other.stdout.strip(), "False")
        release_scheduler_leader()
        successor = subprocess.run(cmd, check=True, capture_output=True, text=True)
        self.assertEqual(successor.stdout.strip(), "True")

    def test_existing_scheduler_code_registers_once_without_immediate_run(self):
        class FakeScheduler:
            running = False

            def __init__(self):
                self.jobs = []
                self.listeners = []

            def add_listener(self, callback, events):
                self.listeners.append((callback, events))

            def remove_listener(self, callback):
                self.listeners = [entry for entry in self.listeners if entry[0] is not callback]

            def add_job(self, callback, trigger, **kwargs):
                self.jobs.append((callback, trigger, kwargs))

            def start(self):
                self.running = True

        scheduler = FakeScheduler()
        calls = []
        def must_not_send(*args, **kwargs):
            raise AssertionError("Boot may not run automation")

        namespace = {
            "os": os, "DB_PATH": self.path, "SAFE_MODE": False,
            "ENABLE_SCHEDULER": True, "scheduler": scheduler,
            "acquire_scheduler_leader": lambda path: True,
            "release_scheduler_leader": lambda: calls.append("released"),
            "run_automation_if_due": must_not_send,
            "_automation_scheduler_event": lambda event: None,
            "_record_scheduler_next_run": lambda reason: None,
            "EVENT_JOB_SUBMITTED": 1, "EVENT_JOB_EXECUTED": 2,
            "EVENT_JOB_ERROR": 4, "EVENT_JOB_MISSED": 8,
            "set_setting": lambda key, value: calls.append((key, value)),
        }
        _load_legacy_function("_ensure_scheduler_started", namespace)
        namespace["_ensure_scheduler_started"]()
        namespace["_ensure_scheduler_started"]()
        self.assertEqual(len(scheduler.jobs), 1)
        self.assertEqual(len(scheduler.listeners), 1)
        callback, trigger, options = scheduler.jobs[0]
        self.assertIs(callback, must_not_send)
        self.assertEqual(trigger, "interval")
        self.assertEqual(options["id"], "automation_loop")
        self.assertEqual(options["max_instances"], 1)
        self.assertTrue(options["coalesce"])
        self.assertEqual(calls, [("automation:scheduler_interval_minutes", "15")])

    def test_automatic_jobs_fail_closed_before_smtp_or_database(self):
        for name, kind in (("run_birthday_job", "birthday"), ("run_appointment_job", "reminder")):
            with self.subTest(name=name, kind=kind):
                namespace = {
                    "automatic_sending_allowed": lambda requested: requested != kind,
                    "mail_ready": lambda: self.fail("SMTP must not be touched"),
                }
                _load_legacy_function(name, namespace)
                result = namespace[name]()
                self.assertEqual((result["sent"], result["checked"]), (0, 0))

    def test_birthday_and_reminder_gates_are_independent(self):
        namespace = {
            "AUTOMATION_SEND_ENABLED": True,
            "AUTOMATION_BIRTHDAY_SEND_ENABLED": True,
            "AUTOMATION_REMINDER_SEND_ENABLED": False,
            "AUTOMATION_START_DATE": "2026-12-03",
            "APP_TIMEZONE": "Europe/Berlin",
            "local_wall_now": lambda timezone: datetime(2026, 12, 3, 10),
            "sending_allowed": sending_allowed,
        }
        _load_legacy_function("automatic_sending_allowed", namespace)
        allowed = namespace["automatic_sending_allowed"]
        self.assertTrue(allowed("birthday"))
        self.assertFalse(allowed("reminder"))
        namespace["AUTOMATION_BIRTHDAY_SEND_ENABLED"] = False
        namespace["AUTOMATION_REMINDER_SEND_ENABLED"] = True
        self.assertFalse(allowed("birthday"))
        self.assertTrue(allowed("reminder"))
        namespace["AUTOMATION_SEND_ENABLED"] = False
        self.assertFalse(allowed("birthday"))
        self.assertFalse(allowed("reminder"))
        namespace["AUTOMATION_SEND_ENABLED"] = True
        namespace["AUTOMATION_START_DATE"] = "2026-12-04"
        self.assertFalse(allowed("birthday"))
        self.assertFalse(allowed("reminder"))


def _load_legacy_function(name, namespace):
    """Exercise the actual legacy function without importing Flask or live data."""
    source = (Path(__file__).resolve().parents[1] / "salon_karola_legacy.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    function = next(node for node in tree.body
                    if isinstance(node, ast.FunctionDef) and node.name == name)
    function.decorator_list = []
    code = compile(ast.Module(body=[function], type_ignores=[]), "salon_karola_legacy.py", "exec")
    exec(code, namespace)


if __name__ == "__main__":
    unittest.main()
