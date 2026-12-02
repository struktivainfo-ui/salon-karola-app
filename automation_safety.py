"""Fail-closed safeguards for the existing email automation.

Uses the existing app_settings and email_log tables; it does not migrate customer data.
An ambiguous SMTP outcome remains reserved until a human reconciles it.
"""

import os
import sqlite3
import hashlib
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


_leader_file = None


def local_wall_now(timezone="Europe/Berlin", instant=None):
    """Use the configured timezone, even if the host process uses UTC."""
    moment = instant or datetime.now(ZoneInfo(timezone))
    return moment.astimezone(ZoneInfo(timezone)).replace(tzinfo=None)


def sending_allowed(enabled, start_date, today=None):
    """Require both explicit approval flags and a local cutover date."""
    if not enabled or not start_date:
        return False
    try:
        start = date.fromisoformat(start_date)
    except ValueError:
        return False
    return (today or date.today()) >= start


def birthday_candidates(conn, today):
    """Select only today's birthdays, with no catch-up on prior dates."""
    return conn.execute(
        """SELECT * FROM _Customers
           WHERE _mail IS NOT NULL AND TRIM(_mail) <> ''
             AND _birthdate IS NOT NULL AND _birthdate <> ''
             AND COALESCE(_name, '') <> '__MANUELLER_TERMIN__'
             AND strftime('%m-%d', _birthdate) = ?""",
        (today.strftime("%m-%d"),),
    ).fetchall()


def reminder_due(appointment_at, reminder_hours, status, now, timezone="Europe/Berlin"):
    """Return true only for a future, currently due appointment reminder."""
    if (status or "geplant").strip().lower() in {"erledigt", "storniert", "nicht erschienen"}:
        return False
    try:
        when = datetime.fromisoformat(appointment_at)
        if when.tzinfo is not None:
            when = when.astimezone(ZoneInfo(timezone)).replace(tzinfo=None)
        hours = int(reminder_hours or 24)
    except (TypeError, ValueError):
        return False
    return when > now >= when - timedelta(hours=hours)


def recipient_day_key(kind, recipient, today):
    digest = hashlib.sha256(recipient.strip().casefold().encode("utf-8")).hexdigest()
    return f"delivery:{kind}:{today.isoformat()}:{digest}"


def acquire_scheduler_leader(directory):
    """Hold an OS file lock for the lifetime of the scheduler process."""
    global _leader_file
    if _leader_file is not None:
        return True
    lock_path = Path(directory) / ".automation_scheduler.lock"
    lock_file = open(lock_path, "a+b")
    try:
        if os.name == "nt":
            import msvcrt

            if lock_file.tell() == 0:
                lock_file.write(b"\0")
                lock_file.flush()
            lock_file.seek(0)
            msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (OSError, BlockingIOError):
        lock_file.close()
        return False
    _leader_file = lock_file
    return True


def release_scheduler_leader():
    """Release the leader lock during controlled shutdown or a failed start."""
    global _leader_file
    if _leader_file is None:
        return
    if os.name == "nt":
        import msvcrt

        _leader_file.seek(0)
        msvcrt.locking(_leader_file.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(_leader_file.fileno(), fcntl.LOCK_UN)
    _leader_file.close()
    _leader_file = None


def reserve_delivery(db_path, key, customer_id, kind, recipient, subject, body, now,
                     group_key=None):
    """Atomically reserve a delivery and log the attempt before touching SMTP.

    Returns the log ID, or None if previously sent or reserved. Reservations are
    deliberately not automatically expired: SMTP can accept a message and then
    disconnect before reporting success.
    """
    with closing(sqlite3.connect(db_path, timeout=30)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM app_settings WHERE key=?", (key,)).fetchone():
            return None
        if group_key and conn.execute("SELECT 1 FROM app_settings WHERE key=?", (group_key,)).fetchone():
            return None
        if kind == "birthday":
            previously_sent = conn.execute(
                """SELECT 1 FROM email_log WHERE email_type='birthday'
                   AND customer_id=? AND status='sent'
                   AND substr(sent_at, 1, 4)=? LIMIT 1""",
                (customer_id, str(now.year)),
            ).fetchone()
        else:
            previously_sent = conn.execute(
                """SELECT 1 FROM email_log WHERE email_type='appointment_email'
                   AND customer_id=? AND recipient=? AND subject=?
                   AND status='sent' AND substr(sent_at, 1, 10)=? LIMIT 1""",
                (customer_id, recipient, subject, now.date().isoformat()),
            ).fetchone()
        if previously_sent:
            return None
        if conn.execute(
            """SELECT 1 FROM email_log WHERE email_type=? AND lower(recipient)=?
               AND status='sent' AND substr(sent_at, 1, 10)=? LIMIT 1""",
            (kind, recipient.strip().casefold(), now.date().isoformat()),
        ).fetchone():
            return None
        conn.execute(
            "INSERT INTO app_settings(key,value) VALUES (?,?)",
            (key, "reserved:" + now.isoformat(timespec="seconds")),
        )
        if group_key:
            conn.execute(
                "INSERT INTO app_settings(key,value) VALUES (?,?)",
                (group_key, "reserved:" + now.isoformat(timespec="seconds")),
            )
        cur = conn.execute(
            """INSERT INTO email_log
               (customer_id,email_type,subject,body,recipient,sent_at,status,error_message)
               VALUES (?,?,?,?,?,?,?,?)""",
            (customer_id, kind, subject, body[:280], recipient,
             now.isoformat(timespec="seconds"), "pending", None),
        )
        return cur.lastrowid


def finish_delivery(db_path, key, log_id, success, now, error="", appointment_id=None):
    """Finalize the attempt and reminder marker in a single transaction."""
    with closing(sqlite3.connect(db_path, timeout=30)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM app_settings WHERE key=?", (key,)).fetchone()
        if not row or not row[0].startswith("reserved:"):
            raise RuntimeError("Versandreservierung fehlt oder ist nicht eindeutig.")
        status = "sent" if success else "error"
        updated = conn.execute(
            "UPDATE email_log SET status=?,error_message=? WHERE id=? AND status='pending'",
            (status, None if success else error[:500], log_id),
        ).rowcount
        if updated != 1:
            raise RuntimeError("Versandprotokoll fehlt oder wurde bereits abgeschlossen.")
        conn.execute(
            "UPDATE app_settings SET value=? WHERE key=?",
            (("sent:" if success else "uncertain:") + now.isoformat(timespec="seconds"), key),
        )
        if success and appointment_id is not None:
            conn.execute(
                "UPDATE appointments SET reminder_sent_at=? WHERE id=? AND reminder_sent_at IS NULL",
                (now.isoformat(timespec="seconds"), appointment_id),
            )
