
import csv
from contextlib import closing
import hashlib
import hmac
import io
import os
import re
import shutil
import smtplib
import secrets
import sqlite3
import tempfile
import unicodedata
import zipfile
import json
import calendar as pycalendar
import requests
from datetime import datetime, timedelta
from email.message import EmailMessage
from functools import wraps
from pathlib import Path
from zoneinfo import ZoneInfo
from urllib.parse import quote
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.events import (
    EVENT_JOB_ERROR,
    EVENT_JOB_EXECUTED,
    EVENT_JOB_MISSED,
    EVENT_JOB_SUBMITTED,
)
from automation_safety import (
    acquire_scheduler_leader,
    release_scheduler_leader,
    reserve_delivery,
    finish_delivery,
    sending_allowed,
    local_wall_now,
    birthday_candidates,
    reminder_due,
    recipient_day_key,
)
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    jsonify,
    flash,
    g,
    redirect,
    render_template,
    request,
    send_file,
    send_from_directory,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from webauthn import (
        generate_authentication_options,
        generate_registration_options,
        options_to_json,
        verify_authentication_response,
        verify_registration_response,
    )
    from webauthn.helpers.structs import (
        AuthenticationCredential,
        AuthenticatorSelectionCriteria,
        PublicKeyCredentialDescriptor,
        RegistrationCredential,
        ResidentKeyRequirement,
        UserVerificationRequirement,
    )
except Exception:
    generate_authentication_options = None
    generate_registration_options = None
    options_to_json = None
    verify_authentication_response = None
    verify_registration_response = None
    AuthenticationCredential = None
    AuthenticatorSelectionCriteria = None
    PublicKeyCredentialDescriptor = None
    RegistrationCredential = None
    ResidentKeyRequirement = None
    UserVerificationRequirement = None

try:
    from pywebpush import WebPushException, webpush
except Exception:
    WebPushException = Exception
    webpush = None

try:
    from google.auth.transport.requests import Request as GoogleAuthRequest
    from google.oauth2 import service_account
except Exception:
    GoogleAuthRequest = None
    service_account = None

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

KNOWN_RENDER_DISK_MOUNTS = [
    Path("/opt/render/project/src/data"),
    Path("/var/data"),
]


def known_render_disk_mounts():
    mounts = []
    seen = set()
    for mount in KNOWN_RENDER_DISK_MOUNTS:
        text = str(mount)
        if text in seen:
            continue
        seen.add(text)
        mounts.append(mount)
    return mounts


def _normalized_path_text(path_like):
    try:
        path = Path(path_like).resolve(strict=False)
    except Exception:
        path = Path(path_like)
    text = str(path).replace("\\", "/").rstrip("/")
    if text.startswith("//"):
        text = "/" + text.lstrip("/")
    return text or "/"


def detect_render_disk_mount(path_like):
    path_text = _normalized_path_text(path_like)
    for mount in known_render_disk_mounts():
        mount_text = _normalized_path_text(mount)
        if path_text == mount_text or path_text.startswith(mount_text + "/"):
            return mount
    return None


def validate_runtime_database(*, require_customers_table=False):
    db_path = DB_PATH
    issues = []
    placeholder_lastname = "__MANUELLER_TERMIN__"

    if production_like_runtime() and not db_path.is_absolute():
        issues.append("DATABASE_PATH ist nicht absolut.")

    if production_like_runtime() and not detect_render_disk_mount(db_path):
        mounts = ", ".join(str(item) for item in known_render_disk_mounts())
        issues.append(f"DATABASE_PATH liegt nicht in einem bekannten Render-Disk-Mount ({mounts}).")

    if production_like_runtime() and not db_path.exists():
        issues.append("Produktive Datenbankdatei wurde nicht gefunden.")

    if issues:
        raise RuntimeError("Produktivschutz: " + " ".join(issues))

    if not db_path.exists():
        return {
            "database_exists": False,
            "database_readable": False,
            "is_sqlite": False,
            "has_customers_table": False,
            "customer_count": None,
            "database_size_bytes": 0,
        }

    try:
        uri = f"file:{db_path.as_posix()}?mode=ro"
        with sqlite3.connect(uri, uri=True) as conn:
            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()}
            has_customers_table = "_Customers" in tables
            if require_customers_table and not has_customers_table:
                raise RuntimeError("Produktive Datenbank ist lesbar, aber Tabelle _Customers fehlt.")
            customer_count = None
            if has_customers_table:
                customer_count = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM _Customers WHERE COALESCE(_name, '') <> ?",
                        (placeholder_lastname,),
                    ).fetchone()[0]
                )
            return {
                "database_exists": True,
                "database_readable": True,
                "is_sqlite": True,
                "has_customers_table": has_customers_table,
                "customer_count": customer_count,
                "database_size_bytes": db_path.stat().st_size if db_path.exists() else 0,
            }
    except sqlite3.DatabaseError as exc:
        raise RuntimeError(f"Produktive Datenbank ist keine lesbare SQLite-Datei: {exc}") from exc
    except sqlite3.Error as exc:
        raise RuntimeError(f"Produktive Datenbank konnte nicht gelesen werden: {exc}") from exc


def _resolve_database_path():
    explicit = (os.getenv("DATABASE_PATH") or "").strip()
    if explicit:
        return Path(explicit)

    running_on_render = bool((os.getenv("RENDER") or "").strip() or (os.getenv("RENDER_EXTERNAL_URL") or "").strip())
    if running_on_render:
        for mount in known_render_disk_mounts():
            if mount.exists():
                return mount / "salon_karola.db"
        # Never fall back to a project-root SQLite file in Render-like environments.
        return known_render_disk_mounts()[0] / "salon_karola.db"

    return BASE_DIR / "salon_karola.db"


def _resolve_backup_dir():
    explicit = (os.getenv("BACKUP_DIR") or "").strip()
    if explicit:
        return Path(explicit)

    # Keep backups on the same storage as the database by default.
    return DB_PATH.parent / "backups"


DB_PATH = _resolve_database_path()
BACKUP_DIR = _resolve_backup_dir()
APP_TIMEZONE = os.getenv("APP_TIMEZONE", "Europe/Berlin")
os.environ.setdefault("TZ", APP_TIMEZONE)
try:
    import time as _time
    if hasattr(_time, "tzset"):
        _time.tzset()
except Exception:
    pass


def persistence_diagnosis():
    db_path = DB_PATH.resolve()
    db_dir = db_path.parent
    backup_dir = BACKUP_DIR.resolve()
    explicit_db_path = bool((os.getenv("DATABASE_PATH") or "").strip())
    explicit_backup_dir = bool((os.getenv("BACKUP_DIR") or "").strip())
    running_on_render = bool((os.getenv("RENDER") or "").strip() or (os.getenv("RENDER_EXTERNAL_URL") or "").strip())
    active_mount = detect_render_disk_mount(db_path)
    backup_mount = detect_render_disk_mount(backup_dir)
    render_persistent_disk = bool(active_mount)
    backup_on_persistent_disk = bool(backup_mount)
    absolute_database_path = db_path.is_absolute()

    if running_on_render and (not absolute_database_path):
        level = "Risiko vorhanden"
        note = "Render erkannt, aber DATABASE_PATH ist nicht absolut."
    elif running_on_render and not render_persistent_disk:
        level = "Risiko vorhanden"
        note = "Render erkannt, aber Datenbank liegt nicht in einem bekannten Persistent-Disk-Mount."
    elif running_on_render and render_persistent_disk:
        level = "Sicher dauerhaft gespeichert"
        note = f"Render Persistent Disk aktiv ({active_mount})."
    elif explicit_db_path:
        level = "Sicher dauerhaft gespeichert"
        note = "Expliziter DATABASE_PATH gesetzt."
    else:
        level = "Risiko vorhanden"
        note = "Kein expliziter DATABASE_PATH gesetzt; lokale Pfade können je nach Umgebung flüchtig sein."

    return {
        "level": level,
        "note": note,
        "running_on_render": running_on_render,
        "database_path_explicit": explicit_db_path,
        "backup_dir_explicit": explicit_backup_dir,
        "database_path_absolute": absolute_database_path,
        "database_dir": str(db_dir),
        "backup_dir": str(backup_dir),
        "known_render_disk_mounts": [str(item) for item in known_render_disk_mounts()],
        "detected_render_disk_mount": str(active_mount) if active_mount else "",
        "backup_render_disk_mount": str(backup_mount) if backup_mount else "",
        "render_persistent_disk_path": render_persistent_disk,
        "backup_on_persistent_disk": backup_on_persistent_disk,
    }


def running_on_render():
    return bool((os.getenv("RENDER") or "").strip() or (os.getenv("RENDER_EXTERNAL_URL") or "").strip())


def production_like_runtime():
    node_env = (os.getenv("NODE_ENV") or "").strip().lower()
    flask_env = (os.getenv("FLASK_ENV") or "").strip().lower()
    return running_on_render() or node_env == "production" or flask_env == "production"


def ensure_persistent_storage_ready(require_writable=False):
    if not production_like_runtime():
        return

    db_dir = DB_PATH.parent
    backup_dir = BACKUP_DIR
    db_mount = detect_render_disk_mount(DB_PATH)
    backup_mount = detect_render_disk_mount(backup_dir)

    if not DB_PATH.is_absolute():
        raise RuntimeError("Produktivschutz: DATABASE_PATH muss in produktionsähnlicher Umgebung absolut sein.")
    if not db_mount:
        mounts = ", ".join(str(item) for item in known_render_disk_mounts())
        raise RuntimeError(f"Produktivschutz: DATABASE_PATH muss auf Render innerhalb eines bekannten Persistent-Disk-Mounts liegen ({mounts}).")
    if not backup_dir.is_absolute():
        raise RuntimeError("Produktivschutz: BACKUP_DIR muss in produktionsähnlicher Umgebung absolut sein.")
    if not backup_mount:
        mounts = ", ".join(str(item) for item in known_render_disk_mounts())
        raise RuntimeError(f"Produktivschutz: BACKUP_DIR muss auf Render innerhalb eines bekannten Persistent-Disk-Mounts liegen ({mounts}).")
    if not db_dir.exists():
        raise RuntimeError("Render-Disk-Pfad nicht gefunden: Datenbankordner existiert nicht.")
    if require_writable:
        backup_dir.mkdir(parents=True, exist_ok=True)
        if not os.access(str(db_dir), os.W_OK):
            raise RuntimeError("Keine Schreibrechte auf dem Render-Datenbankpfad.")
        if not os.access(str(backup_dir), os.W_OK):
            raise RuntimeError("Keine Schreibrechte auf dem Render-Backup-Pfad.")


def explain_import_error(exc):
    msg = str(exc or "").strip()
    low = msg.lower()
    if "no such file or directory" in low:
        return "Import fehlgeschlagen: Datei oder Zielpfad wurde nicht gefunden."
    if "readonly" in low or "read-only" in low:
        return "Import fehlgeschlagen: Schreibrechte auf Datenbank/Render-Disk fehlen."
    if "unable to open database file" in low:
        return "Import fehlgeschlagen: Datenbankpfad ist ungültig oder nicht erreichbar."
    if "file is not a database" in low:
        return "Import fehlgeschlagen: Die hochgeladene Datei ist keine gültige SQLite-Datenbank."
    if "_customers" in low:
        return "Import fehlgeschlagen: Datei ist keine gültige Salon-Karola-Datenbank (_Customers fehlt)."
    if "backup" in low:
        return "Import fehlgeschlagen: Backup vor Import konnte nicht erstellt werden."
    if "disk" in low and "full" in low:
        return "Import fehlgeschlagen: Render-Disk hat keinen freien Speicher."
    if "produkt" in low and "schutz" in low:
        return msg
    return "Import fehlgeschlagen: Bitte Render-Disk-Pfad, Schreibrechte und Dateiinhalt prüfen."

app = Flask(
    __name__,
    template_folder=str(BASE_DIR / "templates"),
    static_folder=str(BASE_DIR / "static"),
)
_secret_key = os.getenv("SECRET_KEY") or os.getenv("FLASK_SECRET_KEY")
if not _secret_key:
    if production_like_runtime():
        raise RuntimeError(
            "SECRET_KEY muss als Umgebungsvariable gesetzt sein. "
            "Bitte in Render unter Environment Variables eintragen."
        )
    _secret_key = "dev-only-insecure-key-change-me"
    import warnings
    warnings.warn("SECRET_KEY nicht gesetzt — nur für lokale Entwicklung!", stacklevel=2)
app.secret_key = _secret_key
app.config["MAX_CONTENT_LENGTH"] = 4 * 1024 * 1024
app.permanent_session_lifetime = timedelta(days=45)
app.json.ensure_ascii = False
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = production_like_runtime()


def log_storage_context_once():
    try:
        snapshot = validate_runtime_database(require_customers_table=False)
        app.logger.info(
            "App-Startkontext: render=%s production_like=%s secret_key_present=%s db_path=%s db_exists=%s db_readable=%s customers_table=%s customer_count=%s db_dir_exists=%s backup_dir=%s backup_dir_exists=%s port=%s",
            running_on_render(),
            production_like_runtime(),
            bool((os.getenv("SECRET_KEY") or os.getenv("FLASK_SECRET_KEY"))),
            str(DB_PATH),
            snapshot.get("database_exists"),
            snapshot.get("database_readable"),
            snapshot.get("has_customers_table"),
            snapshot.get("customer_count"),
            DB_PATH.parent.exists(),
            str(BACKUP_DIR),
            BACKUP_DIR.exists(),
            (os.getenv("PORT") or "").strip() or "n/a",
        )
    except Exception as exc:
        try:
            app.logger.warning(
                "App-Startkontext konnte nicht vollständig gelesen werden: secret_key_present=%s db_path=%s db_exists=%s port=%s error=%s",
                bool((os.getenv("SECRET_KEY") or os.getenv("FLASK_SECRET_KEY"))),
                str(DB_PATH),
                DB_PATH.exists(),
                (os.getenv("PORT") or "").strip() or "n/a",
                exc,
            )
        except Exception:
            pass


log_storage_context_once()


@app.after_request
def add_no_cache_headers(response):
    try:
        if response.mimetype == "text/html" and "charset=" not in (response.headers.get("Content-Type", "").lower()):
            response.headers["Content-Type"] = "text/html; charset=utf-8"
        elif response.mimetype == "application/json" and "charset=" not in (response.headers.get("Content-Type", "").lower()):
            response.headers["Content-Type"] = "application/json; charset=utf-8"
        elif response.mimetype == "application/manifest+json" and "charset=" not in (response.headers.get("Content-Type", "").lower()):
            response.headers["Content-Type"] = "application/manifest+json; charset=utf-8"
        if request.path in ["/", "/login", "/safe-start", "/diagnose", "/calendar", "/database-tools", "/templates", "/api/templates/live"] or response.mimetype in {"text/html", "application/javascript", "application/json", "application/manifest+json"}:
            response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
            response.headers["Pragma"] = "no-cache"
            response.headers["Expires"] = "0"
    except Exception:
        pass
    return response


def apply_no_cache_headers(response):
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    return response


def json_no_store(payload, status=200):
    response = jsonify(payload)
    response.status_code = status
    return apply_no_cache_headers(response)


def secret_key_status():
    secret_key = os.getenv("SECRET_KEY")
    flask_secret_key = os.getenv("FLASK_SECRET_KEY")
    source = ""
    configured = False
    if secret_key:
        source = "SECRET_KEY"
        configured = True
    elif flask_secret_key:
        source = "FLASK_SECRET_KEY"
        configured = True
    elif _secret_key == "dev-only-insecure-key-change-me":
        source = "development-fallback"
    return {
        "configured": configured,
        "source": source or "missing",
        "production_like_runtime": production_like_runtime(),
        "render_start_blocked_when_missing": production_like_runtime() and not configured,
    }


def latest_customer_rows(limit=10, db=None, scope="all"):
    conn = db or get_db()
    latest_created_select = "created_at" if customer_has_column("created_at") else "'' AS created_at"
    latest_order_sql = "ORDER BY COALESCE(created_at, '') DESC, _id DESC" if customer_has_column("created_at") else "ORDER BY _id DESC"
    rows = conn.execute(
        f"""
        SELECT _id, _firstname, _name, _mail, {latest_created_select}
        FROM _Customers
        WHERE {visible_customer_condition('_Customers')}
          AND {customer_scope_condition('_Customers', scope)}
        {latest_order_sql}
        LIMIT ?
        """,
        (max(1, int(limit)),),
    ).fetchall()
    items = []
    for row in rows:
        items.append(
            {
                "id": row["_id"],
                "firstname": row["_firstname"] or "",
                "lastname": row["_name"] or "",
                "name": customer_full_name(row),
                "email": row["_mail"] or "",
                "created_at": row["created_at"] or "",
            }
        )
    return items


def latest_archived_customer_rows(limit=10, db=None):
    return latest_customer_rows(limit=limit, db=db, scope="archived")


def customer_audit_snapshot(db=None, latest_limit=25, duplicate_limit=25):
    conn = db or get_db()
    count_stats = exact_customer_counts(db=conn)
    latest_items = latest_customer_rows(limit=latest_limit, db=conn, scope="all")
    latest_archived_items = latest_archived_customer_rows(limit=latest_limit, db=conn)
    hidden_items = desktop_hidden_customer_rows(db=conn)
    all_rows = all_customer_debug_rows(db=conn)
    mobile_sql = customer_mobile_reference("_Customers") or "''"
    phone_sql = customer_personal_phone_reference("_Customers") or "''"
    duplicates = conn.execute(
        f"""
        SELECT
            LOWER(TRIM(COALESCE(_firstname, ''))) AS firstname_key,
            LOWER(TRIM(COALESCE(_name, ''))) AS lastname_key,
            LOWER(TRIM(COALESCE({mobile_sql}, {phone_sql}, ''))) AS phone_key,
            LOWER(TRIM(COALESCE(_mail, ''))) AS email_key,
            COUNT(*) AS cnt,
            GROUP_CONCAT(_id) AS ids
        FROM _Customers
        WHERE {visible_customer_condition('_Customers')}
        GROUP BY firstname_key, lastname_key, phone_key, email_key
        HAVING COUNT(*) > 1
        ORDER BY cnt DESC, lastname_key ASC, firstname_key ASC
        LIMIT ?
        """,
        (max(1, int(duplicate_limit)),),
    ).fetchall()
    duplicate_items = []
    for row in duplicates:
        duplicate_items.append(
            {
                "firstname": row["firstname_key"] or "",
                "lastname": row["lastname_key"] or "",
                "phone": row["phone_key"] or "",
                "email": row["email_key"] or "",
                "count": int(row["cnt"] or 0),
                "ids": [part for part in str(row["ids"] or "").split(",") if part],
            }
        )
    return {
        "raw_customer_rows": count_stats["total_customers"],
        "visible_customer_count": count_stats["desktop_visible_customers"],
        "hidden_customer_rows": count_stats["desktop_hidden_customers"],
        "count_stats": count_stats,
        "latest_customers": latest_items,
        "latest_archived_customers": latest_archived_items,
        "empty_name_customers": [row for row in all_rows if row["empty_name"]][:20],
        "without_phone_customers": [row for row in all_rows if not row["has_phone"]][:20],
        "desktop_hidden_customers": hidden_items[:20],
        "duplicate_candidates": duplicate_items,
        "duplicate_group_count": len(duplicate_items),
        "csv_export_url": url_for("export_customers"),
    }


def database_candidates_snapshot():
    candidates = []
    seen = set()
    possible_paths = [DB_PATH, BASE_DIR / "salon_karola.db"]
    try:
        if BACKUP_DIR.exists():
            possible_paths.extend(sorted(BACKUP_DIR.glob("*.sqlite"), reverse=True)[:5])
    except Exception:
        pass

    for raw_path in possible_paths:
        try:
            path = Path(raw_path).resolve()
        except Exception:
            path = Path(raw_path)
        key = str(path)
        if key in seen:
            continue
        seen.add(key)
        info = {
            "path": key,
            "exists": path.exists(),
            "size_bytes": path.stat().st_size if path.exists() else 0,
            "customer_count": None,
            "appointment_count": None,
            "within_known_render_disk_mount": bool(detect_render_disk_mount(path)),
            "detected_render_disk_mount": str(detect_render_disk_mount(path) or ""),
        }
        if path.exists():
            try:
                with sqlite3.connect(path) as conn:
                    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")}
                    if "_Customers" in tables:
                        info["customer_count"] = int(
                            conn.execute(
                                "SELECT COUNT(*) FROM _Customers WHERE COALESCE(_name, '') <> ?",
                                (MANUAL_PLACEHOLDER_LASTNAME,),
                            ).fetchone()[0]
                        )
                    if "appointments" in tables:
                        info["appointment_count"] = int(conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0])
                    info["target_count_matches_402"] = info["customer_count"] == 402
            except Exception as exc:
                info["error"] = str(exc)
        candidates.append(info)
    return candidates


def active_database_target_status(db=None, target_count=402):
    conn = db or get_db()
    visible_count = saved_customer_count(db=conn)
    return {
        "target_customer_count": int(target_count),
        "active_customer_count": int(visible_count or 0),
        "target_count_matches": int(visible_count or 0) == int(target_count),
        "warning": (
            f"Aktive DB hat nur {int(visible_count or 0)} sichtbare Kontakte; Zielbestand sind {int(target_count)}."
            if int(visible_count or 0) < int(target_count)
            else ""
        ),
    }


CUSTOMER_ACTIVE_COLUMN_CANDIDATES = ["is_active", "active", "status_active"]
CUSTOMER_DELETED_COLUMN_CANDIDATES = ["is_deleted", "deleted", "deleted_flag", "soft_deleted"]
CUSTOMER_ARCHIVED_COLUMN_CANDIDATES = ["archived", "is_archived", "archived_flag", "archived_at"]
CUSTOMER_UPDATED_AT_COLUMN_CANDIDATES = ["updated_at", "modified_at", "last_updated_at"]


def _row_flag_value(row, column_names):
    for column_name in column_names:
        if column_name in row.keys():
            value = row[column_name]
            if value is None:
                continue
            if isinstance(value, (int, float)):
                return bool(value)
            raw = str(value).strip().lower()
            if raw in {"1", "true", "yes", "ja", "active", "archived", "deleted"}:
                return True
            if raw in {"0", "false", "no", "nein", ""}:
                return False
            return True
    return False


def _row_first_value(row, column_names):
    for column_name in column_names:
        if column_name in row.keys():
            return row[column_name]
    return ""


def all_customer_debug_rows(db=None):
    conn = db or get_db()
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    rows = conn.execute(
        f"""
        SELECT c.*,
               COALESCE({mobile_sql}, '') AS mobile_phone,
               COALESCE({phone_sql}, '') AS phone_phone
        FROM _Customers c
        ORDER BY COALESCE(c._name, '') COLLATE NOCASE ASC,
                 COALESCE(c._firstname, '') COLLATE NOCASE ASC,
                 c._id ASC
        """
    ).fetchall()
    items = []
    for row in rows:
        firstname = (row["_firstname"] or "").strip() if "_firstname" in row.keys() else ""
        lastname = (row["_name"] or "").strip() if "_name" in row.keys() else ""
        phone = ((row["mobile_phone"] or "").strip() if "mobile_phone" in row.keys() else "") or ((row["phone_phone"] or "").strip() if "phone_phone" in row.keys() else "")
        is_deleted = _row_flag_value(row, CUSTOMER_DELETED_COLUMN_CANDIDATES)
        is_archived = _row_flag_value(row, CUSTOMER_ARCHIVED_COLUMN_CANDIDATES)
        has_explicit_active = any(column_name in row.keys() for column_name in CUSTOMER_ACTIVE_COLUMN_CANDIDATES)
        explicit_active = _row_flag_value(row, CUSTOMER_ACTIVE_COLUMN_CANDIDATES) if has_explicit_active else True
        visible_in_desktop_list = lastname != MANUAL_PLACEHOLDER_LASTNAME
        item = {
            "id": row["_id"],
            "name": customer_full_name(row),
            "firstname": firstname,
            "lastname": lastname,
            "phone": phone,
            "email": (row["_mail"] or "").strip() if "_mail" in row.keys() and row["_mail"] else "",
            "created_at": (_row_first_value(row, ["created_at"]) or ""),
            "updated_at": (_row_first_value(row, CUSTOMER_UPDATED_AT_COLUMN_CANDIDATES) or ""),
            "is_active": bool(explicit_active and not is_deleted and not is_archived),
            "is_deleted": bool(is_deleted),
            "archived": bool(is_archived),
            "source": "manual_placeholder" if lastname == MANUAL_PLACEHOLDER_LASTNAME else "database",
            "empty_name": not bool((firstname + lastname).strip()),
            "has_phone": bool(phone),
            "visible_in_desktop_list": bool(visible_in_desktop_list),
        }
        items.append(item)
    return items


def exact_customer_counts(db=None):
    rows = all_customer_debug_rows(db=db)
    total_customers = len(rows)
    active_customers = sum(1 for row in rows if row["is_active"])
    archived_customers = sum(1 for row in rows if row["archived"])
    deleted_flag_customers = sum(1 for row in rows if row["is_deleted"])
    customers_with_empty_name = sum(1 for row in rows if row["empty_name"])
    customers_with_phone = sum(1 for row in rows if row["has_phone"])
    customers_without_phone = total_customers - customers_with_phone
    desktop_visible_customers = sum(1 for row in rows if row["visible_in_desktop_list"])
    return {
        "total_customers": total_customers,
        "active_customers": active_customers,
        "archived_customers": archived_customers,
        "deleted_flag_customers": deleted_flag_customers,
        "customers_with_empty_name": customers_with_empty_name,
        "customers_with_phone": customers_with_phone,
        "customers_without_phone": customers_without_phone,
        "desktop_visible_customers": desktop_visible_customers,
        "desktop_hidden_customers": total_customers - desktop_visible_customers,
    }


def desktop_hidden_customer_rows(db=None):
    return [row for row in all_customer_debug_rows(db=db) if not row["visible_in_desktop_list"]]


APP_VERSION = "Salon Karola App 2026-06-18-render-disk-guard-1"
# -*- coding: utf-8 -*-

def env_bool(name, default=False):
    raw = os.getenv(name)
    if raw is None:
        return bool(default)
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


SAFE_MODE = env_bool("SAFE_MODE", False)
# Optionale Systeme bleiben standardmäßig aus und werden nur bewusst aktiviert.
ENABLE_PUSH = env_bool("ENABLE_PUSH", False)
ENABLE_SCHEDULER = env_bool("ENABLE_SCHEDULER", False)
AUTOMATION_SEND_ENABLED = env_bool("AUTOMATION_SEND_ENABLED", False)
AUTOMATION_BIRTHDAY_SEND_ENABLED = env_bool("AUTOMATION_BIRTHDAY_SEND_ENABLED", False)
AUTOMATION_REMINDER_SEND_ENABLED = env_bool("AUTOMATION_REMINDER_SEND_ENABLED", False)
AUTOMATION_START_DATE = (os.getenv("AUTOMATION_START_DATE") or "").strip()
# Browser-PWA und Web-Service-Worker bleiben dauerhaft deaktiviert.
ENABLE_SERVICE_WORKER = False
ENABLE_FIREBASE = env_bool("ENABLE_FIREBASE", False)
CONFIGURED_STAFF_MEMBERS = ["Jessi", "Sven"]
RETIRED_STAFF_NAMES = {"Ute"}
ADMIN_STAFF_NAMES = {"Sven"}
PRIMARY_BOOKING_STAFF = ["Jessi"]
SERVICE_PRESETS = [
    {"id": "schneiden", "label": "Schneiden", "active": 30, "processing": 0},
    {"id": "foehnen", "label": "Foehnen", "active": 30, "processing": 0},
    {"id": "waschen", "label": "Waschen", "active": 15, "processing": 0},
    {"id": "legen", "label": "Legen", "active": 30, "processing": 0},
    {"id": "dauerwelle", "label": "Dauerwelle", "active": 45, "processing": 45},
    {"id": "farbe", "label": "Farbe", "active": 30, "processing": 45},
    {"id": "straehnen", "label": "Straehnen", "active": 45, "processing": 45},
    {"id": "sonstiges", "label": "Sonstiges", "active": 30, "processing": 0},
]
SERVICE_PRESET_MAP = {item["id"]: item for item in SERVICE_PRESETS}
STAFF_MEMBERS = list(CONFIGURED_STAFF_MEMBERS)
STAFF_OPTIONS = ["Alle", *STAFF_MEMBERS]
DEFAULT_STAFF = STAFF_MEMBERS[0]
MANUAL_PLACEHOLDER_LASTNAME = "__MANUELLER_TERMIN__"
MANUAL_PLACEHOLDER_FIRSTNAME = "Versteckter Kontakt"
AUTO_BACKUP_KEEP = int(os.getenv("AUTO_BACKUP_KEEP", "21"))

scheduler = BackgroundScheduler(timezone=APP_TIMEZONE)
AUTOMATION_MIN_INTERVAL_SECONDS = int(os.getenv("AUTOMATION_MIN_INTERVAL_SECONDS", "300"))
_BOOT_DONE = False
QR_CUSTOMER_RATE_LIMIT = {}
QR_CUSTOMER_RATE_LIMIT_WINDOW_SECONDS = 10 * 60
QR_CUSTOMER_RATE_LIMIT_MAX_POSTS = int(os.getenv("QR_CUSTOMER_RATE_LIMIT_MAX_POSTS", "8"))


# ---------- Auth ----------
def safe_next_target(raw_target, fallback_endpoint="index"):
    fallback_url = url_for(fallback_endpoint)
    target = (raw_target or "").strip()
    if not target:
        return fallback_url
    if not target.startswith("/") or target.startswith("//"):
        return fallback_url
    if target.startswith("/\\") or "\\\\" in target or "\x00" in target:
        return fallback_url
    return target


def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not session.get("admin_logged_in"):
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Bitte zuerst anmelden."}), 401
            next_target = request.full_path if request.query_string else request.path
            return redirect(url_for("login", next=safe_next_target(next_target, fallback_endpoint="login")))
        if (session.get("staff_name") or "").strip() in RETIRED_STAFF_NAMES:
            session.clear()
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Dieses Mitarbeiterkonto ist nicht mehr aktiv."}), 403
            flash("Dieses Mitarbeiterkonto ist nicht mehr aktiv.")
            return redirect(url_for("login"))
        return view(*args, **kwargs)
    return wrapped


def admin_required(view):
    @wraps(view)
    @login_required
    def wrapped(*args, **kwargs):
        if not is_admin_session():
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Dieser Bereich ist nur für Sven/Admin sichtbar."}), 403
            flash("Dieser Bereich ist nur für Sven/Admin sichtbar.")
            return redirect(url_for("staff_today"))
        return view(*args, **kwargs)
    return wrapped


def staff_or_admin_required(view):
    @wraps(view)
    @login_required
    def wrapped(*args, **kwargs):
        return view(*args, **kwargs)
    return wrapped


def safe_user_error():
    return "Die Aktion konnte nicht ausgeführt werden. Bitte erneut versuchen oder Sven informieren."


@app.errorhandler(404)
def handle_not_found(exc):
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": "Der angefragte Bereich wurde nicht gefunden."}), 404
    if session.get("admin_logged_in"):
        flash("Diese Seite wurde nicht gefunden.")
        return redirect(url_for("calendar_view"))
    return redirect(url_for("login"))


@app.errorhandler(500)
def handle_internal_server_error(exc):
    try:
        app.logger.exception("500 auf %s", request.path, exc_info=exc)
    except Exception:
        pass

    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": safe_user_error()}), 500

    if session.get("admin_logged_in") and request.endpoint != "calendar_view":
        try:
            flash(safe_user_error())
        except Exception:
            pass
        return redirect(url_for("calendar_view"))

    return (
        "<h1>Interner Serverfehler</h1><p>Die Seite konnte gerade nicht geladen werden.</p>",
        500,
        {"Content-Type": "text/html; charset=utf-8"},
    )



@app.errorhandler(405)
def handle_method_not_allowed(exc):
    try:
        app.logger.warning("405 auf %s %s", request.method, request.path)
    except Exception:
        pass
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": "Diese Aktion ist für diese URL nicht erlaubt."}), 405
    if session.get("admin_logged_in"):
        flash(f"Aktion nicht erlaubt (HTTP 405) auf {request.path} mit Methode {request.method}.")
        return redirect(request.referrer or url_for("calendar_view"))
    return redirect(url_for("login"))


def hash_password(password):
    return generate_password_hash(password or "")


def password_is_hashed(value):
    value = (value or "").strip()
    return value.startswith("pbkdf2:") or value.startswith("scrypt:")


def verify_password(stored_password, candidate_password):
    stored_password = stored_password or ""
    candidate_password = candidate_password or ""
    if password_is_hashed(stored_password):
        try:
            return check_password_hash(stored_password, candidate_password)
        except Exception:
            return False
    return stored_password == candidate_password


def staff_account_configs():
    accounts = []
    for member in CONFIGURED_STAFF_MEMBERS:
        env_prefix = member.upper()
        username_default = "sven" if member == "Sven" else member.lower()
        password_fallback = os.getenv("ADMIN_PASSWORD") if member == "Sven" else ""
        username = (os.getenv(f"{env_prefix}_USERNAME") or (os.getenv("ADMIN_USERNAME") if member == "Sven" else "") or username_default).strip() or username_default
        password = os.getenv(f"{env_prefix}_PASSWORD") or password_fallback
        display_name = (os.getenv(f"{env_prefix}_DISPLAY_NAME") or member).strip() or member
        accounts.append({"staff_name": member, "username": username, "password": password, "display_name": display_name})
    return accounts


def get_staff_members(db=None):
    fallback = list(dict.fromkeys(CONFIGURED_STAFF_MEMBERS))
    try:
        conn = db or get_db()
        rows = conn.execute(
            """
            SELECT staff_name
            FROM staff_users
            WHERE COALESCE(staff_name, '') <> ''
              AND COALESCE(is_active, 1) = 1
            ORDER BY created_at ASC, id ASC
            """
        ).fetchall()
    except Exception:
        rows = []
    names = []
    for row in rows:
        name = (row["staff_name"] or "").strip()
        if name and name not in RETIRED_STAFF_NAMES and name not in names:
            names.append(name)
    return names or fallback


def staff_display_name(staff_name, default=None):
    name = (staff_name or "").strip()
    if name in RETIRED_STAFF_NAMES:
        return "Ehemalige Mitarbeiterin"
    return name or default or DEFAULT_STAFF


def get_staff_options(db=None):
    return ["Alle", *get_staff_members(db)]


def get_default_staff(db=None):
    members = get_staff_members(db)
    return members[0] if members else DEFAULT_STAFF


def normalize_service_selection(raw_value):
    if isinstance(raw_value, (list, tuple)):
        items = raw_value
    else:
        items = str(raw_value or "").split(",")
    selected = []
    for item in items:
        key = re.sub(r"[^a-z0-9_-]+", "", str(item).strip().lower())
        if key and key in SERVICE_PRESET_MAP and key not in selected:
            selected.append(key)
    return selected


def service_summary_from_selection(selected_services):
    labels = [SERVICE_PRESET_MAP[item]["label"] for item in selected_services if item in SERVICE_PRESET_MAP]
    return " + ".join(labels)


def service_time_defaults(selected_services):
    active = 0
    processing = 0
    for item in selected_services:
        preset = SERVICE_PRESET_MAP.get(item)
        if not preset:
            continue
        active += int(preset.get("active") or 0)
        processing += int(preset.get("processing") or 0)
    return active or 30, processing


def rounded_duration(value, default=30, minimum=0, maximum=480):
    minutes = _safe_int(value, default=default, minimum=minimum, maximum=maximum)
    if minutes <= 0:
        return 0
    return max(15, int((minutes + 14) // 15) * 15)


def appointment_payload_from_form(form, *, db=None):
    default_staff = get_default_staff(db)
    selected_services = normalize_service_selection(
        form.getlist("selected_services") or form.get("selected_services")
    )
    computed_summary = service_summary_from_selection(selected_services)
    service_summary = (form.get("service_summary") or computed_summary).strip() or computed_summary
    default_active, default_processing = service_time_defaults(selected_services)
    if not selected_services:
        default_active, default_processing = 30, 0

    appointment_at = (form.get("appointment_at") or "").strip()
    active_until = (form.get("active_until") or "").strip()
    finish_at = (form.get("finish_at") or "").strip()
    start_dt = _parse_dt_safe(appointment_at)
    active_until_dt = _parse_dt_safe(active_until)
    finish_dt = _parse_dt_safe(finish_at)

    duration_minutes = rounded_duration(
        form.get("duration_minutes"),
        default=default_active,
        minimum=15,
        maximum=480,
    )
    processing_minutes = rounded_duration(
        form.get("processing_minutes"),
        default=default_processing,
        minimum=0,
        maximum=480,
    )

    if start_dt and active_until_dt and active_until_dt > start_dt:
        active_minutes = int((active_until_dt - start_dt).total_seconds() // 60)
        duration_minutes = rounded_duration(active_minutes, default=default_active, minimum=15, maximum=480)

    if start_dt and finish_dt and finish_dt > start_dt:
        total_minutes = int((finish_dt - start_dt).total_seconds() // 60)
        remaining_minutes = max(0, total_minutes - duration_minutes)
        processing_minutes = rounded_duration(remaining_minutes, default=default_processing, minimum=0, maximum=480)
    elif start_dt and active_until_dt and active_until_dt <= start_dt:
        duration_minutes = rounded_duration(default_active, default=30, minimum=15, maximum=480)

    raw_title = (form.get("title") or "").strip()
    title = raw_title if raw_title and raw_title != "Salon-Termin" else (service_summary or "Salon-Termin")
    return {
        "title": title,
        "service_codes": ",".join(selected_services),
        "service_summary": service_summary,
        "duration_minutes": duration_minutes,
        "processing_minutes": processing_minutes,
        "status": (form.get("status") or "geplant").strip() or "geplant",
        "staff_name": _normalize_staff_name(form.get("staff_name"), default=default_staff, db=db),
        "notes": (form.get("notes") or "").strip(),
        "reminder_hours": _safe_int(form.get("reminder_hours", "24") or 24, default=24, minimum=0, maximum=720),
    }


def default_login_options(db=None):
    config_map = {item["staff_name"]: item for item in staff_account_configs()}
    return [{"staff_name": name, "label": (config_map.get(name, {}).get("display_name") or name)} for name in get_staff_members(db)]


def user_has_password(user_row):
    if not user_row:
        return False
    return bool((user_row["password"] or "").strip())


def fetch_user_for_staff(conn, staff_name):
    return conn.execute(
        "SELECT * FROM staff_users WHERE staff_name = ? LIMIT 1",
        (staff_name,),
    ).fetchone()


def resolve_staff_name_for_user(user_row, db=None):
    if not user_row:
        return get_default_staff(db)
    staff_members = get_staff_members(db)
    staff_name = (user_row["staff_name"] or "").strip() if "staff_name" in user_row.keys() else ""
    if staff_name in staff_members:
        return staff_name
    username = (user_row["username"] or "").strip().lower() if "username" in user_row.keys() else ""
    display_name = (user_row["display_name"] or "").strip().lower() if "display_name" in user_row.keys() else ""
    for member in staff_members:
        if username == member.lower() or display_name == member.lower():
            return member
    return get_default_staff(db)


def is_admin_staff_name(staff_name, db=None):
    normalized = _normalize_staff_name(staff_name, default=get_default_staff(db), db=db)
    conn = db or get_db()
    row = conn.execute(
        "SELECT is_admin FROM staff_users WHERE staff_name = ? LIMIT 1",
        (normalized,),
    ).fetchone()
    return bool(row and row["is_admin"])


def is_admin_session():
    return bool(session.get("admin_logged_in")) and is_admin_staff_name(session.get("staff_name"))


def current_ui_world():
    if not session.get("admin_logged_in"):
        return "public"
    if is_admin_session():
        return "staff" if (session.get("ui_world") or "admin").strip().lower() == "staff" else "admin"
    return "staff"


def is_staff_world_session():
    return bool(session.get("admin_logged_in")) and current_ui_world() == "staff"


def is_admin_world_session():
    return bool(session.get("admin_logged_in")) and current_ui_world() == "admin"


def set_ui_world(world):
    next_world = (world or "").strip().lower()
    if not is_admin_session():
        session["ui_world"] = "staff"
        return "staff"
    session["ui_world"] = "staff" if next_world == "staff" else "admin"
    return session["ui_world"]


def default_route_after_login(staff_name):
    if SAFE_MODE:
        if is_admin_staff_name(staff_name):
            return url_for("test_admin_dashboard")
        return url_for("test_staff_today")
    if is_admin_staff_name(staff_name):
        return url_for("admin_home")
    return url_for("staff_today")


def current_staff_name(db=None):
    if session.get("admin_logged_in"):
        return _normalize_staff_name(session.get("staff_name"), default=get_default_staff(db), db=db)
    return get_default_staff(db)


def staff_members_for_simple_mode(db=None):
    members = get_staff_members(db)
    preferred = [name for name in PRIMARY_BOOKING_STAFF if name in members]
    if preferred:
        return preferred
    without_admin = [name for name in members if not is_admin_staff_name(name, db=db)]
    return without_admin or members


def default_staff_for_simple_mode(db=None):
    current = current_staff_name(db)
    simple_members = staff_members_for_simple_mode(db)
    if current in simple_members:
        return current
    return simple_members[0] if simple_members else get_default_staff(db)


def login_user(user, *, staff_name=None, remember_device=False):
    resolved_staff = staff_name or resolve_staff_name_for_user(user)
    session.clear()
    session.permanent = bool(remember_device)
    session["admin_logged_in"] = True
    session["admin_name"] = user["display_name"] or user["username"]
    session["staff_name"] = resolved_staff
    session["username"] = user["username"]
    session["ui_world"] = "admin" if is_admin_staff_name(resolved_staff) else "staff"


def passkeys_ready():
    return all([
        generate_authentication_options,
        generate_registration_options,
        options_to_json,
        verify_authentication_response,
        verify_registration_response,
        AuthenticationCredential,
        AuthenticatorSelectionCriteria,
        PublicKeyCredentialDescriptor,
        RegistrationCredential,
        ResidentKeyRequirement,
        UserVerificationRequirement,
    ])


def current_passkey_rp_id():
    configured = (os.getenv("WEBAUTHN_RP_ID") or "").strip()
    if configured:
        return configured
    host = (request.host or "").split(":", 1)[0].strip().lower()
    return host or "localhost"


def current_passkey_origin():
    configured = (os.getenv("WEBAUTHN_ORIGIN") or "").strip()
    if configured:
        return configured.rstrip("/")
    return request.url_root.rstrip("/")


def current_passkey_rp_name():
    return (os.getenv("WEBAUTHN_RP_NAME") or "Salon Karola").strip() or "Salon Karola"


def configured_app_server_url():
    config_path = BASE_DIR / "capacitor.config.json"
    try:
        payload = json.loads(config_path.read_text(encoding="utf-8"))
    except Exception:
        return ""
    server = payload.get("server") or {}
    return str(server.get("url") or "").strip()


def request_looks_like_android_webview(user_agent=""):
    raw = str(user_agent or "").strip().lower()
    return bool(raw) and "android" in raw and (" wv" in raw or "; wv" in raw or "version/" in raw or "capacitor" in raw)


def passkey_credentials_for_user(db, user_id):
    return db.execute(
        "SELECT * FROM webauthn_credentials WHERE user_id = ? ORDER BY created_at ASC",
        (user_id,),
    ).fetchall()


def find_passkey_by_credential_id(db, credential_id):
    return db.execute(
        "SELECT wc.*, su.username, su.display_name, su.staff_name FROM webauthn_credentials wc JOIN staff_users su ON su.id = wc.user_id WHERE wc.credential_id = ? LIMIT 1",
        (credential_id,),
    ).fetchone()


# ---------- Database helpers ----------
def get_db():
    if "db" not in g:
        if production_like_runtime():
            validate_runtime_database(require_customers_table=True)
        else:
            DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def get_setting(key, default=""):
    try:
        from flask import g as _g
        if "db" in _g:
            row = _g.db.execute("SELECT value FROM app_settings WHERE key = ?", (key,)).fetchone()
            return row[0] if row else default
    except RuntimeError:
        pass
    with closing(sqlite3.connect(DB_PATH)) as conn:
        row = conn.execute("SELECT value FROM app_settings WHERE key = ?", (key,)).fetchone()
        return row[0] if row else default


def set_setting(key, value):
    try:
        from flask import g as _g
        conn = _g.db if "db" in _g else None
        if conn:
            conn.execute(
                """
                INSERT INTO app_settings(key, value) VALUES(?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, value),
            )
            return
    except RuntimeError:
        pass
    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute(
            """
            INSERT INTO app_settings(key, value) VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, value),
        )
        conn.commit()


def visible_customer_condition(alias="c"):
    prefix = f"{alias}." if alias else ""
    return f"COALESCE({prefix}_name, '') <> '{MANUAL_PLACEHOLDER_LASTNAME}'"


def customer_scope_value(raw_scope, *, allow_all=False):
    scope = (raw_scope or "").strip().lower()
    allowed = {"active", "archived"}
    if allow_all:
        allowed.add("all")
    return scope if scope in allowed else "active"


def customer_scope_condition(alias="c", scope="active"):
    prefix = f"{alias}." if alias else ""
    archived_expr = f"COALESCE({prefix}is_archived, 0)"
    if scope == "archived":
        return f"{archived_expr} = 1"
    if scope == "all":
        return "1=1"
    return f"{archived_expr} = 0"


def customer_is_archived_row(row):
    return _row_flag_value(row, CUSTOMER_ARCHIVED_COLUMN_CANDIDATES)


def customer_is_deleted_row(row):
    return _row_flag_value(row, CUSTOMER_DELETED_COLUMN_CANDIDATES)


def customer_lifecycle_label(row):
    if customer_is_deleted_row(row):
        return "Gelöscht markiert"
    if customer_is_archived_row(row):
        return "Archiviert"
    return "Aktiv"


def ensure_manual_placeholder_customer(conn):
    row = conn.execute(
        "SELECT _id FROM _Customers WHERE COALESCE(_name, '') = ? LIMIT 1",
        (MANUAL_PLACEHOLDER_LASTNAME,),
    ).fetchone()
    if row:
        return row[0] if not isinstance(row, sqlite3.Row) else row["_id"]
    cur = conn.execute(
        """
        INSERT INTO _Customers(_name, _firstname, _mail, _birthdate, _notes, Customer_Adresse, Customer_PersönlichesTelefon, Customer_Mobiltelefon, Customer_Postleitzahl, Customer_Stadt)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            MANUAL_PLACEHOLDER_LASTNAME,
            MANUAL_PLACEHOLDER_FIRSTNAME,
            None,
            None,
            "Interner technischer Platzhalter für manuell erfasste Termine.",
            "",
            "",
            "",
            "",
            "",
        ),
    )
    return cur.lastrowid


def acquire_automation_lock(ttl_seconds=120):
    now = local_wall_now(APP_TIMEZONE)
    lock_until = (now + timedelta(seconds=ttl_seconds)).isoformat(timespec="seconds")
    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM app_settings WHERE key = ?", ("automation:lock_until",)).fetchone()
        existing_until = _parse_dt_safe(row[0]) if row and row[0] else None
        if existing_until and existing_until > now:
            conn.rollback()
            return False
        conn.execute(
            """
            INSERT INTO app_settings(key, value) VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            ("automation:lock_until", lock_until),
        )
        conn.commit()
        return True


def release_automation_lock():
    try:
        set_setting("automation:lock_until", "")
    except Exception:
        pass

def table_columns(table_name):
    try:
        rows = get_db().execute(f'PRAGMA table_info("{table_name}")').fetchall()
        return [row[1] for row in rows]
    except Exception:
        return []


def customer_columns():
    return set(table_columns("_Customers"))


def customer_has_column(column_name):
    return column_name in customer_columns()


BONUS_CARD_TOKEN_BYTES = 24
BONUS_CARD_TARGET_VISITS = 12
BONUS_CARD_CRM_BASE_URL = "https://salon-karola-crm.onrender.com/bonuscard"
BONUS_CARD_PUBLIC_BASE_URL = "https://salonkarola.de/bonuscard"
BONUS_CONFIRM_CRM_BASE_URL = "https://salon-karola-crm.onrender.com/admin/bonus/confirm"


def _connection_table_columns(conn, table_name):
    return [row[1] for row in conn.execute(f'PRAGMA table_info("{table_name}")').fetchall()]


def _bonus_card_columns_ready(conn):
    columns = set(_connection_table_columns(conn, "_Customers"))
    return {
        "bonus_card_token",
        "bonus_visits",
        "bonus_rewards_redeemed",
        "bonus_card_created_at",
    }.issubset(columns)


def generate_bonus_card_token():
    return secrets.token_urlsafe(BONUS_CARD_TOKEN_BYTES)


def bonus_card_token_exists(conn, token, exclude_customer_id=None):
    if not token:
        return False
    params = [token]
    exclusion = ""
    if exclude_customer_id is not None:
        exclusion = " AND _id <> ?"
        params.append(exclude_customer_id)
    row = conn.execute(
        f"SELECT 1 FROM _Customers WHERE bonus_card_token = ?{exclusion} LIMIT 1",
        params,
    ).fetchone()
    return row is not None


def unique_bonus_card_token(conn, exclude_customer_id=None):
    for _ in range(20):
        token = generate_bonus_card_token()
        if not bonus_card_token_exists(conn, token, exclude_customer_id=exclude_customer_id):
            return token
    raise RuntimeError("Konnte keinen eindeutigen Bonuscard-Token erzeugen.")


def ensure_customer_bonus_card(conn, customer_id):
    if not customer_id or not _bonus_card_columns_ready(conn):
        return ""
    row = conn.execute(
        """
        SELECT bonus_card_token, bonus_visits, bonus_rewards_redeemed, bonus_card_created_at
        FROM _Customers
        WHERE _id = ?
        LIMIT 1
        """,
        (customer_id,),
    ).fetchone()
    if not row:
        return ""

    token = row["bonus_card_token"] if isinstance(row, sqlite3.Row) else row[0]
    visits = row["bonus_visits"] if isinstance(row, sqlite3.Row) else row[1]
    rewards = row["bonus_rewards_redeemed"] if isinstance(row, sqlite3.Row) else row[2]
    created_at = row["bonus_card_created_at"] if isinstance(row, sqlite3.Row) else row[3]

    assignments = []
    params = []
    if not (token or "").strip() or bonus_card_token_exists(conn, token, exclude_customer_id=customer_id):
        token = unique_bonus_card_token(conn, exclude_customer_id=customer_id)
        assignments.append("bonus_card_token = ?")
        params.append(token)
    if visits is None:
        assignments.append("bonus_visits = ?")
        params.append(0)
    if rewards is None:
        assignments.append("bonus_rewards_redeemed = ?")
        params.append(0)
    if not (created_at or "").strip():
        assignments.append("bonus_card_created_at = ?")
        params.append(datetime.now().isoformat(timespec="seconds"))

    if assignments:
        params.append(customer_id)
        conn.execute(
            f"UPDATE _Customers SET {', '.join(assignments)} WHERE _id = ?",
            params,
        )
    return token or ""


def ensure_all_customer_bonus_cards(conn):
    if not _bonus_card_columns_ready(conn):
        return 0
    rows = conn.execute(
        f"""
        SELECT _id
        FROM _Customers
        WHERE {visible_customer_condition('_Customers')}
        ORDER BY _id
        """
    ).fetchall()
    for row in rows:
        customer_id = row["_id"] if isinstance(row, sqlite3.Row) else row[0]
        ensure_customer_bonus_card(conn, customer_id)
    return len(rows)


def bonus_card_link(token, *, public=False):
    if not token:
        return ""
    base = BONUS_CARD_PUBLIC_BASE_URL if public else BONUS_CARD_CRM_BASE_URL
    return f"{base}/{token}"


def bonus_card_context(customer):
    token = _row_value(customer, "bonus_card_token") or ""
    try:
        visits = int(_row_value(customer, "bonus_visits", default=0) or 0)
    except (TypeError, ValueError):
        visits = 0
    visits = min(max(visits, 0), BONUS_CARD_TARGET_VISITS)
    try:
        rewards = int(_row_value(customer, "bonus_rewards_redeemed", default=0) or 0)
    except (TypeError, ValueError):
        rewards = 0
    return {
        "token": token,
        "visits": visits,
        "target": BONUS_CARD_TARGET_VISITS,
        "rewards_redeemed": rewards,
        "crm_link": bonus_card_link(token),
        "public_link": bonus_card_link(token, public=True),
    }


def public_bonus_card_context(customer, next_appointment=None):
    token = (_row_value(customer, "bonus_card_token") or "").strip()
    first_name = ((_row_value(customer, "_firstname") or "").strip())[:80]
    try:
        visits = int(_row_value(customer, "bonus_visits", default=0) or 0)
    except (TypeError, ValueError):
        visits = 0
    visits = max(0, visits)
    filled_stamps = min(visits, BONUS_CARD_TARGET_VISITS)
    try:
        rewards = int(_row_value(customer, "bonus_rewards_redeemed", default=0) or 0)
    except (TypeError, ValueError):
        rewards = 0
    return {
        "token": token,
        "first_name": first_name,
        "visits": visits,
        "filled_stamps": filled_stamps,
        "target": BONUS_CARD_TARGET_VISITS,
        "reward_available": visits >= BONUS_CARD_TARGET_VISITS,
        "celebration_key": f"{token}:{rewards}:{BONUS_CARD_TARGET_VISITS}",
        "stamp_slots": list(range(1, BONUS_CARD_TARGET_VISITS + 1)),
        "next_appointment": public_appointment_context(next_appointment),
    }


def bonus_confirm_url(token):
    if not token:
        return ""
    return f"{BONUS_CONFIRM_CRM_BASE_URL}/{token}"


def bonus_confirm_qr_url(token):
    confirm_url = bonus_confirm_url(token)
    if not confirm_url:
        return ""
    return f"https://api.qrserver.com/v1/create-qr-code/?size=320x320&data={quote(confirm_url, safe='')}"


def bonus_today():
    return datetime.now().date().isoformat()


def bonus_actor_name():
    return (session.get("staff_name") or session.get("admin_name") or "Salon Karola").strip()


def bonus_today_stamp_row(db, customer_id, visit_date=None):
    visit_date = visit_date or bonus_today()
    return db.execute(
        """
        SELECT *
        FROM bonus_stamps
        WHERE customer_id = ?
          AND visit_date = ?
          AND COALESCE(voided, 0) = 0
        LIMIT 1
        """,
        (customer_id, visit_date),
    ).fetchone()


def bonus_card_detail_context(db, customer):
    context = bonus_card_context(customer)
    customer_id = customer["_id"]
    today_stamp = bonus_today_stamp_row(db, customer_id)
    context.update(
        {
            "filled_stamps": min(max(context["visits"], 0), BONUS_CARD_TARGET_VISITS),
            "stamp_slots": list(range(1, BONUS_CARD_TARGET_VISITS + 1)),
            "today_stamped": bool(today_stamp),
            "status_text": "Heute bereits gestempelt" if today_stamp else "Heute noch kein Stempel",
            "reward_available": context["visits"] >= BONUS_CARD_TARGET_VISITS,
            "can_stamp_today": not today_stamp and context["visits"] < BONUS_CARD_TARGET_VISITS,
            "confirm_url": bonus_confirm_url(context["token"]),
        }
    )
    return context


def bonus_list_context_for_customer(db, customer):
    try:
        visits = int(_row_value(customer, "bonus_visits", default=0) or 0)
    except (TypeError, ValueError):
        visits = 0
    visits = max(0, visits)
    return {
        "visits": min(visits, BONUS_CARD_TARGET_VISITS),
        "target": BONUS_CARD_TARGET_VISITS,
        "today_stamped": bool(bonus_today_stamp_row(db, customer["_id"])),
        "reward_available": visits >= BONUS_CARD_TARGET_VISITS,
    }


def attach_bonus_list_context(db, customers):
    for customer in customers:
        try:
            customer["bonus_list"] = bonus_list_context_for_customer(db, customer)
        except TypeError:
            pass
    return customers


def load_bonus_customer_by_token(db, token):
    token = (token or "").strip()[:180]
    if not token:
        return None
    return db.execute(
        f"""
        SELECT *
        FROM _Customers
        WHERE bonus_card_token = ?
          AND {visible_customer_condition('_Customers')}
        LIMIT 1
        """,
        (token,),
    ).fetchone()


def confirm_bonus_visit(db, customer, *, stamped_by=None):
    customer_id = customer["_id"]
    today = bonus_today()
    if bonus_today_stamp_row(db, customer_id, today):
        return False, "F\u00fcr diesen Kunden wurde heute bereits ein Stempel vergeben."
    try:
        visits = int(_row_value(customer, "bonus_visits", default=0) or 0)
    except (TypeError, ValueError):
        visits = 0
    if visits >= BONUS_CARD_TARGET_VISITS:
        return False, "10 \u20ac Bonus verf\u00fcgbar"

    now = datetime.now().isoformat(timespec="seconds")
    try:
        db.execute(
            """
            INSERT INTO bonus_stamps(customer_id, stamped_at, visit_date, stamped_by, source, voided, note)
            VALUES (?, ?, ?, ?, ?, 0, ?)
            """,
            (customer_id, now, today, stamped_by or bonus_actor_name(), "internal_app", ""),
        )
    except sqlite3.IntegrityError:
        return False, "F\u00fcr diesen Kunden wurde heute bereits ein Stempel vergeben."
    db.execute(
        """
        UPDATE _Customers
        SET bonus_visits = MIN(COALESCE(bonus_visits, 0) + 1, ?)
        WHERE _id = ?
        """,
        (BONUS_CARD_TARGET_VISITS, customer_id),
    )
    if visits + 1 >= BONUS_CARD_TARGET_VISITS:
        return True, "12 Besuche geschafft! Der Kunde erh\u00e4lt 10 \u20ac Gutschrift."
    return True, "Besuch best\u00e4tigt. Der Kunde hat heute einen Stempel erhalten."


def correct_bonus_visit(db, customer_id, *, stamped_by=None):
    row = db.execute(
        """
        SELECT id
        FROM bonus_stamps
        WHERE customer_id = ?
          AND COALESCE(voided, 0) = 0
        ORDER BY stamped_at DESC, id DESC
        LIMIT 1
        """,
        (customer_id,),
    ).fetchone()
    if row:
        note = f"Korrektur -1 durch {stamped_by or bonus_actor_name()} am {datetime.now().isoformat(timespec='seconds')}"
        db.execute("UPDATE bonus_stamps SET voided = 1, note = ? WHERE id = ?", (note, row["id"]))
    db.execute(
        """
        UPDATE _Customers
        SET bonus_visits = MAX(COALESCE(bonus_visits, 0) - 1, 0)
        WHERE _id = ?
        """,
        (customer_id,),
    )


def redeem_bonus_reward(db, customer_id):
    result = db.execute(
        """
        UPDATE _Customers
        SET bonus_rewards_redeemed = COALESCE(bonus_rewards_redeemed, 0) + 1,
            bonus_visits = 0
        WHERE _id = ?
          AND COALESCE(bonus_visits, 0) >= ?
        """,
        (customer_id, BONUS_CARD_TARGET_VISITS),
    )
    return result.rowcount == 1


CUSTOMER_PERSONAL_PHONE_COLUMN = "Customer_PersönlichesTelefon"
CUSTOMER_PERSONAL_PHONE_ALIASES = [
    CUSTOMER_PERSONAL_PHONE_COLUMN,
    "Customer_PersoenlichesTelefon",
    "Customer_Pers?nlichesTelefon",
    "Customer_Pers??nlichesTelefon",
]


def normalized_customer_column_name(column_name):
    normalized = unicodedata.normalize("NFKD", str(column_name))
    return normalized.encode("ascii", "ignore").decode("ascii").casefold().replace("?", "")


def is_customer_personal_phone_column(column_name):
    normalized = normalized_customer_column_name(column_name)
    return normalized.startswith("customer_pers") and normalized.endswith("telefon")


def customer_personal_phone_columns(cols=None):
    available_columns = list(customer_columns() if cols is None else cols)
    matching_columns = []
    for column_name in CUSTOMER_PERSONAL_PHONE_ALIASES:
        if column_name in available_columns and column_name not in matching_columns:
            matching_columns.append(column_name)
    for column_name in available_columns:
        if is_customer_personal_phone_column(column_name) and column_name not in matching_columns:
            matching_columns.append(column_name)
    return matching_columns


def customer_personal_phone_column(cols=None):
    matching_columns = customer_personal_phone_columns(cols)
    return matching_columns[0] if matching_columns else CUSTOMER_PERSONAL_PHONE_COLUMN


def customer_column_reference(column_name, prefix=""):
    cols = customer_columns()
    if column_name not in cols:
        return None
    qualifier = f"{prefix}." if prefix else ""
    return f'{qualifier}"{column_name}"'


def customer_mobile_reference(prefix=""):
    return customer_column_reference("Customer_Mobiltelefon", prefix)


def customer_personal_phone_reference(prefix=""):
    references = [
        customer_column_reference(column_name, prefix)
        for column_name in customer_personal_phone_columns()
    ]
    references = [reference for reference in references if reference]
    if not references:
        return None
    if len(references) == 1:
        return references[0]
    populated_references = [f"NULLIF({reference}, '')" for reference in references]
    return f"COALESCE({', '.join(populated_references)})"


def customer_contact_select_sql(prefix=""):
    email_ref = customer_column_reference("_mail", prefix)
    mobile_ref = customer_mobile_reference(prefix)
    phone_ref = customer_personal_phone_reference(prefix)
    city_ref = customer_column_reference("Customer_Stadt", prefix)
    email_sql = f"COALESCE({email_ref}, '')" if email_ref else "''"
    mobile_sql = f"COALESCE({mobile_ref}, '')" if mobile_ref else "''"
    phone_sql = f"COALESCE({phone_ref}, '')" if phone_ref else "''"
    city_sql = f"COALESCE({city_ref}, '')" if city_ref else "''"
    return email_sql, mobile_sql, phone_sql, city_sql


# ---------- Setup ----------
# ---------- Setup ----------
def init_db():
    if production_like_runtime():
        validate_runtime_database(require_customers_table=True)
    else:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS _Customers (
                _id INTEGER PRIMARY KEY AUTOINCREMENT,
                _name TEXT,
                _firstname TEXT,
                _mail TEXT,
                _birthdate TEXT,
                _notes TEXT,
                Customer_Adresse TEXT,
                Customer_PersönlichesTelefon TEXT,
                Customer_Mobiltelefon TEXT,
                Customer_Postleitzahl TEXT,
                Customer_Stadt TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS appointments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                appointment_at TEXT NOT NULL,
                notes TEXT,
                reminder_hours INTEGER DEFAULT 24,
                reminder_sent_at TEXT,
                created_at TEXT NOT NULL,
                FOREIGN KEY(customer_id) REFERENCES _Customers(_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS email_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER,
                email_type TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL,
                recipient TEXT,
                sent_at TEXT NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS app_settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS bonus_stamps (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                stamped_at TEXT NOT NULL,
                visit_date TEXT NOT NULL,
                stamped_by TEXT DEFAULT '',
                source TEXT DEFAULT 'internal_app',
                voided INTEGER NOT NULL DEFAULT 0,
                note TEXT DEFAULT '',
                FOREIGN KEY(customer_id) REFERENCES _Customers(_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS appointment_pings (
                token TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                created_by TEXT DEFAULT '',
                used_at TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS whatsapp_bot_sessions (
                sender_phone TEXT PRIMARY KEY,
                state TEXT NOT NULL DEFAULT '',
                requested_date TEXT DEFAULT '',
                staff_name TEXT DEFAULT '',
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS whatsapp_booking_requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_message_id TEXT UNIQUE,
                sender_phone TEXT NOT NULL,
                sender_name TEXT DEFAULT '',
                requested_date TEXT NOT NULL,
                requested_time TEXT NOT NULL,
                staff_name TEXT DEFAULT '',
                service_text TEXT DEFAULT '',
                status TEXT NOT NULL DEFAULT 'offen',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS customer_tags (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                tag TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(customer_id, tag),
                FOREIGN KEY(customer_id) REFERENCES _Customers(_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS push_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                endpoint TEXT NOT NULL UNIQUE,
                subscription_json TEXT NOT NULL,
                provider TEXT NOT NULL DEFAULT 'webpush',
                staff_name TEXT NOT NULL DEFAULT 'Jessi',
                device_name TEXT,
                user_agent TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                last_seen_at TEXT,
                last_success_at TEXT,
                last_error TEXT,
                last_test_at TEXT,
                fail_count INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS staff_users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL UNIQUE,
                password TEXT NOT NULL,
                display_name TEXT,
                staff_name TEXT DEFAULT '',
                is_admin INTEGER NOT NULL DEFAULT 0,
                is_active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS _MailTemplates (
                id TEXT PRIMARY KEY,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS webauthn_credentials (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                credential_id TEXT NOT NULL UNIQUE,
                public_key TEXT NOT NULL,
                sign_count INTEGER NOT NULL DEFAULT 0,
                transports TEXT,
                created_at TEXT NOT NULL,
                last_used_at TEXT,
                FOREIGN KEY(user_id) REFERENCES staff_users(id)
            )
            """
        )

        sync_default_mail_templates(conn)

        def add_column_if_missing(table_name, column_name, column_sql, *, fill_sql=None):
            existing = [row[1] for row in conn.execute(f"PRAGMA table_info({table_name})").fetchall()]
            if column_name in existing:
                return
            conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_sql}")
            if fill_sql:
                conn.execute(fill_sql)

        admin_staff_names_sql = ", ".join(f"'{name}'" for name in sorted(ADMIN_STAFF_NAMES))
        customer_existing_columns = set(_connection_table_columns(conn, "_Customers"))
        lifecycle_columns_needed = {"is_archived", "archived_at", "deleted_at"}
        if customer_existing_columns and any(column_name not in customer_existing_columns for column_name in lifecycle_columns_needed):
            try:
                backup_before_customer_delete_feature()
            except Exception as exc:
                try:
                    app.logger.warning("Backup vor Kunden-Status-Migration fehlgeschlagen: %s", exc)
                except Exception:
                    pass

        add_column_if_missing("_Customers", "_mail", "TEXT")
        add_column_if_missing("_Customers", "_birthdate", "TEXT")
        add_column_if_missing("_Customers", "_notes", "TEXT")
        add_column_if_missing("_Customers", "Customer_Adresse", "TEXT")
        add_column_if_missing("_Customers", "Customer_PersönlichesTelefon", "TEXT")
        add_column_if_missing("_Customers", "Customer_Mobiltelefon", "TEXT")
        add_column_if_missing("_Customers", "Customer_Postleitzahl", "TEXT")
        add_column_if_missing("_Customers", "Customer_Stadt", "TEXT")
        add_column_if_missing(
            "_Customers",
            "created_at",
            "TEXT",
            fill_sql="UPDATE _Customers SET created_at = CURRENT_TIMESTAMP WHERE created_at IS NULL OR created_at = ''",
        )
        add_column_if_missing("_Customers", "source", "TEXT DEFAULT ''")
        add_column_if_missing("_Customers", "created_via", "TEXT DEFAULT ''")
        add_column_if_missing("_Customers", "privacy_consent_at", "TEXT DEFAULT ''")
        add_column_if_missing("_Customers", "whatsapp_contact_allowed", "INTEGER NOT NULL DEFAULT 0")
        add_column_if_missing("_Customers", "marketing_contact_allowed", "INTEGER NOT NULL DEFAULT 0")
        add_column_if_missing("_Customers", "bonus_card_token", "TEXT")
        add_column_if_missing("_Customers", "bonus_visits", "INTEGER DEFAULT 0")
        add_column_if_missing("_Customers", "bonus_rewards_redeemed", "INTEGER DEFAULT 0")
        add_column_if_missing("_Customers", "bonus_card_created_at", "TEXT")
        add_column_if_missing("_Customers", "is_archived", "INTEGER NOT NULL DEFAULT 0")
        add_column_if_missing("_Customers", "archived_at", "TEXT")
        add_column_if_missing("_Customers", "deleted_at", "TEXT")

        add_column_if_missing("appointments", "status", "TEXT DEFAULT 'geplant'")
        add_column_if_missing("appointments", "staff_name", "TEXT DEFAULT 'Jessi'")
        add_column_if_missing("appointments", "created_by", "TEXT DEFAULT ''")
        add_column_if_missing(
            "appointments",
            "updated_at",
            "TEXT",
            fill_sql="UPDATE appointments SET updated_at = COALESCE(created_at, CURRENT_TIMESTAMP) WHERE updated_at IS NULL OR updated_at = ''",
        )
        add_column_if_missing("appointments", "manual_firstname", "TEXT DEFAULT ''")
        add_column_if_missing("appointments", "manual_lastname", "TEXT DEFAULT ''")
        add_column_if_missing("appointments", "manual_phone", "TEXT DEFAULT ''")
        add_column_if_missing("appointments", "manual_email", "TEXT DEFAULT ''")
        add_column_if_missing("appointments", "service_codes", "TEXT DEFAULT ''")
        add_column_if_missing("appointments", "service_summary", "TEXT DEFAULT ''")
        add_column_if_missing("appointments", "duration_minutes", "INTEGER DEFAULT 30")
        add_column_if_missing("appointments", "processing_minutes", "INTEGER DEFAULT 0")
        add_column_if_missing("appointments", "source", "TEXT DEFAULT ''")
        add_column_if_missing("bonus_stamps", "stamped_by", "TEXT DEFAULT ''")
        add_column_if_missing("bonus_stamps", "source", "TEXT DEFAULT 'internal_app'")
        add_column_if_missing("bonus_stamps", "voided", "INTEGER NOT NULL DEFAULT 0")
        add_column_if_missing("bonus_stamps", "note", "TEXT DEFAULT ''")
        add_column_if_missing(
            "push_subscriptions",
            "provider",
            "TEXT DEFAULT 'webpush'",
            fill_sql="UPDATE push_subscriptions SET provider = CASE WHEN lower(COALESCE(endpoint, '')) LIKE 'fcm:%' THEN 'fcm' ELSE 'webpush' END WHERE provider IS NULL OR provider = ''",
        )
        add_column_if_missing("staff_users", "staff_name", "TEXT DEFAULT ''", fill_sql="UPDATE staff_users SET staff_name = CASE lower(COALESCE(display_name, username, '')) WHEN 'ute' THEN 'Ute' WHEN 'jessi' THEN 'Jessi' WHEN 'sven' THEN 'Sven' ELSE COALESCE(staff_name, '') END")
        add_column_if_missing(
            "staff_users",
            "is_admin",
            "INTEGER NOT NULL DEFAULT 0",
            fill_sql=f"UPDATE staff_users SET is_admin = CASE WHEN staff_name IN ({admin_staff_names_sql}) THEN 1 ELSE 0 END",
        )
        add_column_if_missing("staff_users", "is_active", "INTEGER NOT NULL DEFAULT 1")
        conn.execute(
            f"UPDATE staff_users SET is_admin = CASE WHEN staff_name IN ({admin_staff_names_sql}) THEN 1 ELSE 0 END"
        )
        conn.execute(
            "UPDATE staff_users SET is_active = 0 WHERE staff_name IN ({})".format(
                ", ".join("?" for _ in RETIRED_STAFF_NAMES)
            ),
            tuple(RETIRED_STAFF_NAMES),
        )

        conn.execute("CREATE INDEX IF NOT EXISTS idx_appointments_at ON appointments(appointment_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_whatsapp_booking_requests_status ON whatsapp_booking_requests(status, created_at DESC)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_appointments_staff_at ON appointments(staff_name, appointment_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_appointments_customer_at ON appointments(customer_id, appointment_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_customers_name ON _Customers(_name, _firstname)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_customers_birthdate ON _Customers(_birthdate)")
        ensure_all_customer_bonus_cards(conn)
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_customers_bonus_card_token
            ON _Customers(bonus_card_token)
            WHERE bonus_card_token IS NOT NULL AND TRIM(bonus_card_token) <> ''
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_bonus_stamps_customer ON bonus_stamps(customer_id, stamped_at)")
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_bonus_stamps_customer_visit_active
            ON bonus_stamps(customer_id, visit_date)
            WHERE COALESCE(voided, 0) = 0
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_push_staff ON push_subscriptions(staff_name)")

        ensure_manual_placeholder_customer(conn)
        conn.commit()


def ensure_default_admin(force_reset=False):
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS staff_users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL UNIQUE,
                password TEXT NOT NULL,
                display_name TEXT,
                staff_name TEXT DEFAULT '',
                is_admin INTEGER NOT NULL DEFAULT 0,
                is_active INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            )
            """
        )

        rows = conn.execute("SELECT id, username, password, display_name, staff_name, is_admin, is_active FROM staff_users").fetchall()
        for row in rows:
            stored_password = row[2] or ""
            desired_staff = row[4] or ""
            desired_is_admin = 1 if desired_staff in ADMIN_STAFF_NAMES else 0
            if not desired_staff:
                username_l = (row[1] or "").strip().lower()
                display_l = (row[3] or "").strip().lower()
                for member in STAFF_MEMBERS:
                    if username_l == member.lower() or display_l == member.lower():
                        desired_staff = member
                        desired_is_admin = 1 if desired_staff in ADMIN_STAFF_NAMES else 0
                        break
            updates = []
            params = []
            if stored_password and not password_is_hashed(stored_password):
                updates.append("password = ?")
                params.append(hash_password(stored_password))
            if desired_staff and desired_staff != (row[4] or ""):
                updates.append("staff_name = ?")
                params.append(desired_staff)
            if desired_is_admin != int(row[5] or 0):
                updates.append("is_admin = ?")
                params.append(desired_is_admin)
            desired_is_active = 0 if desired_staff in RETIRED_STAFF_NAMES else 1
            if desired_is_active != int(row[6] if row[6] is not None else 1):
                updates.append("is_active = ?")
                params.append(desired_is_active)
            if updates:
                params.append(row[0])
                conn.execute(f"UPDATE staff_users SET {', '.join(updates)} WHERE id = ?", params)

        for account in staff_account_configs():
            existing = conn.execute("SELECT id, password FROM staff_users WHERE staff_name = ? LIMIT 1", (account["staff_name"],)).fetchone()
            if existing:
                if force_reset and account["password"]:
                    conn.execute(
                        "UPDATE staff_users SET username = ?, password = ?, display_name = ?, staff_name = ?, is_admin = ?, is_active = 1 WHERE id = ?",
                        (account["username"], hash_password(account["password"]), account["display_name"], account["staff_name"], 1 if account["staff_name"] in ADMIN_STAFF_NAMES else 0, existing[0]),
                    )
                elif account["display_name"]:
                    duplicate_username = conn.execute(
                        "SELECT id FROM staff_users WHERE username = ? AND id <> ? LIMIT 1",
                        (account["username"], existing[0]),
                    ).fetchone()
                    if duplicate_username:
                        conn.execute(
                            "UPDATE staff_users SET display_name = ?, staff_name = ?, is_admin = ?, is_active = 1 WHERE id = ?",
                            (account["display_name"], account["staff_name"], 1 if account["staff_name"] in ADMIN_STAFF_NAMES else 0, existing[0]),
                        )
                    else:
                        conn.execute(
                            "UPDATE staff_users SET username = ?, display_name = ?, staff_name = ?, is_admin = ?, is_active = 1 WHERE id = ?",
                            (account["username"], account["display_name"], account["staff_name"], 1 if account["staff_name"] in ADMIN_STAFF_NAMES else 0, existing[0]),
                        )
                continue

            conn.execute(
                """
                INSERT INTO staff_users(username, password, display_name, staff_name, is_admin, is_active, created_at)
                VALUES (?, ?, ?, ?, ?, 1, ?)
                """,
                (
                    account["username"],
                    hash_password(account["password"]) if account["password"] else "",
                    account["display_name"],
                    account["staff_name"],
                    1 if account["staff_name"] in ADMIN_STAFF_NAMES else 0,
                    datetime.now().isoformat(timespec="seconds"),
                ),
            )
        conn.commit()


# ---------- Mail ----------
def email_delivery_mode():
    requested = (os.getenv("EMAIL_PROVIDER") or os.getenv("MAIL_PROVIDER") or "").strip().lower()
    if requested in {"resend", "smtp"}:
        return requested
    if smtp_ready():
        return "smtp"
    if resend_ready():
        return "resend"
    return "none"


def resend_ready():
    api_key = (os.getenv("RESEND_API_KEY") or "").strip()
    sender = (os.getenv("RESEND_FROM") or "").strip()
    return bool(api_key and sender)


def smtp_ready():
    needed = ["SMTP_HOST", "SMTP_PORT", "SMTP_USERNAME", "SMTP_PASSWORD", "SMTP_SENDER"]
    return all((os.getenv(k) or "").strip() for k in needed)


def mail_ready():
    mode = email_delivery_mode()
    if mode == "resend":
        return resend_ready()
    if mode == "smtp":
        return smtp_ready()
    return False


def mail_status_summary():
    resend_from = (os.getenv("RESEND_FROM") or "").strip()
    resend_from_domain = ""
    if "@" in resend_from:
        resend_from_domain = resend_from.split("@", 1)[1].strip(" >")
    requested_provider = (os.getenv("EMAIL_PROVIDER") or os.getenv("MAIL_PROVIDER") or "").strip()
    mode = email_delivery_mode()
    return {
        "requested_provider": requested_provider or "auto",
        "provider": mode,
        "mail_ready": mail_ready(),
        "resend_ready": resend_ready(),
        "smtp_ready": smtp_ready(),
        "resend_from_set": bool(resend_from),
        "resend_from": resend_from,
        "resend_from_domain": resend_from_domain,
        "resend_from_is_onboarding": resend_from.lower().endswith("@resend.dev"),
        "resend_api_key_set": bool((os.getenv("RESEND_API_KEY") or "").strip()),
        "smtp_host_set": bool((os.getenv("SMTP_HOST") or "").strip()),
        "smtp_sender_set": bool((os.getenv("SMTP_SENDER") or "").strip()),
    }


def sms_delivery_mode():
    requested = (os.getenv("SMS_PROVIDER") or "auto").strip().lower()
    if requested in {"twilio", "none", "off", "disabled"}:
        return requested
    if (os.getenv("TWILIO_ACCOUNT_SID") or "").strip() and (os.getenv("TWILIO_AUTH_TOKEN") or "").strip():
        return "twilio"
    return "none"


def sms_ready():
    mode = sms_delivery_mode()
    if mode != "twilio":
        return False
    account_sid = (os.getenv("TWILIO_ACCOUNT_SID") or "").strip()
    auth_token = (os.getenv("TWILIO_AUTH_TOKEN") or "").strip()
    from_number = (os.getenv("TWILIO_FROM_NUMBER") or "").strip()
    messaging_service_sid = (os.getenv("TWILIO_MESSAGING_SERVICE_SID") or "").strip()
    return bool(account_sid and auth_token and (from_number or messaging_service_sid))


def whatsapp_delivery_mode():
    requested = (os.getenv("WHATSAPP_PROVIDER") or "auto").strip().lower()
    if requested in {"meta", "twilio", "none", "off", "disabled"}:
        return requested
    if (os.getenv("WHATSAPP_ACCESS_TOKEN") or "").strip() and (os.getenv("WHATSAPP_PHONE_NUMBER_ID") or "").strip():
        return "meta"
    if (os.getenv("TWILIO_ACCOUNT_SID") or "").strip() and (os.getenv("TWILIO_AUTH_TOKEN") or "").strip() and (os.getenv("TWILIO_WHATSAPP_FROM") or "").strip():
        return "twilio"
    return "none"


def whatsapp_ready():
    mode = whatsapp_delivery_mode()
    if mode == "meta":
        return bool(
            (os.getenv("WHATSAPP_ACCESS_TOKEN") or "").strip()
            and (os.getenv("WHATSAPP_PHONE_NUMBER_ID") or "").strip()
            and (os.getenv("WHATSAPP_GRAPH_API_VERSION") or "").strip()
        )
    if mode != "twilio":
        return False
    return bool(
        (os.getenv("TWILIO_ACCOUNT_SID") or "").strip()
        and (os.getenv("TWILIO_AUTH_TOKEN") or "").strip()
        and (os.getenv("TWILIO_WHATSAPP_FROM") or "").strip()
    )


def send_email_via_resend(to_email, subject, body):
    api_key = (os.getenv("RESEND_API_KEY") or "").strip()
    sender = (os.getenv("RESEND_FROM") or "").strip()
    reply_to = (os.getenv("RESEND_REPLY_TO") or "").strip()

    if not api_key:
        raise RuntimeError("Resend ist nicht vollständig konfiguriert. RESEND_API_KEY fehlt.")
    if not sender:
        raise RuntimeError("Resend ist nicht vollständig konfiguriert. RESEND_FROM fehlt.")

    payload = {
        "from": sender,
        "to": [to_email],
        "subject": subject,
        "text": body,
    }
    if reply_to:
        payload["reply_to"] = reply_to

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "SalonKarolaApp/3.4.1",
    }

    try:
        response = requests.post(
            "https://api.resend.com/emails",
            headers=headers,
            json=payload,
            timeout=30,
        )
        if response.status_code == 403:
            raise RuntimeError(
                "Resend blockiert den Versand, weil die Absenderdomain nicht verifiziert ist oder RESEND_FROM auf die falsche Domain zeigt."
            )
        if response.status_code >= 400:
            raise RuntimeError(f"Resend Fehler: HTTP {response.status_code} {response.text}")
        return response.json()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(f"Resend Netzwerkfehler: {exc}") from exc


def send_email_via_smtp(to_email, subject, body):
    host = (os.getenv("SMTP_HOST") or "").strip()
    port = int((os.getenv("SMTP_PORT") or "587").strip())
    username = (os.getenv("SMTP_USERNAME") or "").strip()
    password = os.getenv("SMTP_PASSWORD") or ""
    sender = (os.getenv("SMTP_SENDER") or username or "").strip()
    use_tls = (os.getenv("SMTP_USE_TLS", "true") or "true").lower() == "true"
    use_ssl = (os.getenv("SMTP_USE_SSL", "false") or "false").lower() == "true"

    if not all([host, port, username, password, sender]):
        raise RuntimeError("SMTP ist nicht vollständig konfiguriert. Bitte SMTP_HOST, SMTP_PORT, SMTP_USERNAME, SMTP_PASSWORD und SMTP_SENDER prüfen.")

    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = to_email
    msg["Subject"] = subject
    msg.set_content(body)

    try:
        if use_ssl:
            with smtplib.SMTP_SSL(host, port, timeout=25) as server:
                server.ehlo()
                server.login(username, password)
                server.send_message(msg)
        else:
            with smtplib.SMTP(host, port, timeout=25) as server:
                server.ehlo()
                if use_tls:
                    server.starttls()
                    server.ehlo()
                server.login(username, password)
                server.send_message(msg)
    except smtplib.SMTPAuthenticationError as exc:
        raise RuntimeError("SMTP Anmeldung fehlgeschlagen. Benutzername oder Passwort stimmen nicht.") from exc
    except smtplib.SMTPConnectError as exc:
        raise RuntimeError("SMTP Verbindung fehlgeschlagen. Host oder Port bitte prüfen.") from exc
    except OSError as exc:
        raise RuntimeError(f"SMTP Netzwerkfehler: {exc}") from exc


def send_email(to_email, subject, body):
    if not (to_email or "").strip():
        raise RuntimeError("Empfänger-E-Mail fehlt.")
    if not mail_ready():
        raise RuntimeError("E-Mail-Versand ist nicht konfiguriert.")
    mode = email_delivery_mode()
    if mode == "resend":
        return send_email_via_resend(to_email, subject, body)
    if mode == "smtp":
        return send_email_via_smtp(to_email, subject, body)
    raise RuntimeError("E-Mail-Versand ist nicht konfiguriert.")


def send_sms_via_twilio(to_number, body):
    account_sid = (os.getenv("TWILIO_ACCOUNT_SID") or "").strip()
    auth_token = (os.getenv("TWILIO_AUTH_TOKEN") or "").strip()
    from_number = (os.getenv("TWILIO_FROM_NUMBER") or "").strip()
    messaging_service_sid = (os.getenv("TWILIO_MESSAGING_SERVICE_SID") or "").strip()

    if not account_sid or not auth_token:
        raise RuntimeError("Twilio ist nicht vollständig konfiguriert. TWILIO_ACCOUNT_SID oder TWILIO_AUTH_TOKEN fehlt.")
    if not from_number and not messaging_service_sid:
        raise RuntimeError("Twilio ist nicht vollständig konfiguriert. Bitte TWILIO_FROM_NUMBER oder TWILIO_MESSAGING_SERVICE_SID setzen.")

    normalized_to = normalized_phone_number(to_number)
    if not normalized_to:
        raise RuntimeError("Es ist keine gültige Mobil- oder Telefonnummer für SMS vorhanden.")

    payload = {
        "To": normalized_to,
        "Body": body,
    }
    if messaging_service_sid:
        payload["MessagingServiceSid"] = messaging_service_sid
    else:
        payload["From"] = from_number

    try:
        response = requests.post(
            f"https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Messages.json",
            auth=(account_sid, auth_token),
            data=payload,
            timeout=30,
        )
        if response.status_code >= 400:
            raise RuntimeError(f"Twilio Fehler: HTTP {response.status_code} {response.text}")
        return response.json()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(f"Twilio Netzwerkfehler: {exc}") from exc


def send_sms(to_number, body):
    mode = sms_delivery_mode()
    if mode == "twilio":
        return send_sms_via_twilio(to_number, body)
    raise RuntimeError("Kein SMS-Provider konfiguriert. Bitte TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN und TWILIO_FROM_NUMBER oder TWILIO_MESSAGING_SERVICE_SID setzen.")


def send_whatsapp_via_twilio(to_number, body):
    account_sid = (os.getenv("TWILIO_ACCOUNT_SID") or "").strip()
    auth_token = (os.getenv("TWILIO_AUTH_TOKEN") or "").strip()
    from_number = (os.getenv("TWILIO_WHATSAPP_FROM") or "").strip()

    if not account_sid or not auth_token or not from_number:
        raise RuntimeError("Twilio WhatsApp ist nicht vollständig konfiguriert. Bitte TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN und TWILIO_WHATSAPP_FROM setzen.")

    normalized_to = normalized_phone_number(to_number)
    if not normalized_to:
        raise RuntimeError("Es ist keine gültige Mobil- oder Telefonnummer für WhatsApp vorhanden.")

    payload = {
        "From": from_number if from_number.startswith("whatsapp:") else f"whatsapp:{from_number}",
        "To": f"whatsapp:{normalized_to}",
        "Body": body,
    }

    try:
        response = requests.post(
            f"https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Messages.json",
            auth=(account_sid, auth_token),
            data=payload,
            timeout=30,
        )
        if response.status_code >= 400:
            raise RuntimeError(f"Twilio WhatsApp Fehler: HTTP {response.status_code} {response.text}")
        return response.json()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(f"Twilio WhatsApp Netzwerkfehler: {exc}") from exc


def send_whatsapp_via_meta(to_number, body):
    access_token = (os.getenv("WHATSAPP_ACCESS_TOKEN") or "").strip()
    phone_number_id = (os.getenv("WHATSAPP_PHONE_NUMBER_ID") or "").strip()
    graph_api_version = (os.getenv("WHATSAPP_GRAPH_API_VERSION") or "").strip()
    normalized_to = normalized_phone_number(to_number)
    if not access_token or not phone_number_id or not graph_api_version:
        raise RuntimeError("WhatsApp Cloud API ist nicht vollständig konfiguriert.")
    if not normalized_to:
        raise RuntimeError("Es ist keine gültige Mobil- oder Telefonnummer für WhatsApp vorhanden.")
    try:
        response = requests.post(
            f"https://graph.facebook.com/{graph_api_version}/{phone_number_id}/messages",
            headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
            json={"messaging_product": "whatsapp", "to": normalized_to, "type": "text", "text": {"body": body}},
            timeout=30,
        )
        if response.status_code >= 400:
            raise RuntimeError(f"WhatsApp Cloud API Fehler: HTTP {response.status_code} {response.text}")
        return response.json()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(f"WhatsApp Cloud API Netzwerkfehler: {exc}") from exc


def send_whatsapp(to_number, body):
    mode = whatsapp_delivery_mode()
    if mode == "meta":
        return send_whatsapp_via_meta(to_number, body)
    if mode == "twilio":
        return send_whatsapp_via_twilio(to_number, body)
    raise RuntimeError("Kein WhatsApp-Provider konfiguriert.")


# ---------- Utilities ----------
def _row_value(row, *keys, default=""):
    if row is None:
        return default
    aliases = {
        "Customer_PersoenlichesTelefon": [
            CUSTOMER_PERSONAL_PHONE_COLUMN,
            "Customer_PersoenlichesTelefon",
            "Customer_Pers?nlichesTelefon",
            "Customer_Pers??nlichesTelefon",
        ],
        CUSTOMER_PERSONAL_PHONE_COLUMN: [
            CUSTOMER_PERSONAL_PHONE_COLUMN,
            "Customer_PersoenlichesTelefon",
            "Customer_Pers?nlichesTelefon",
            "Customer_Pers??nlichesTelefon",
        ],
    }
    available = set(row.keys()) if hasattr(row, "keys") else set()
    for key in keys:
        candidates = list(aliases.get(key, [key]))
        if is_customer_personal_phone_column(key):
            candidates.extend(
                column_name
                for column_name in available
                if is_customer_personal_phone_column(column_name)
                and column_name not in candidates
            )
        for candidate in candidates:
            if candidate in available:
                value = row[candidate]
                if value is None:
                    continue
                if isinstance(value, str):
                    if value.strip():
                        return value
                else:
                    return value
    return default


def customer_full_name(customer):
    first_name = _row_value(customer, "_firstname") or ""
    last_name = _row_value(customer, "_name") or ""
    return f"{first_name} {last_name}".strip() or "Kunde"


def customer_phone(customer):
    return _row_value(customer, "Customer_Mobiltelefon", "Customer_PersoenlichesTelefon") or ""


COMMUNICATION_TEMPLATE_CATALOG = {
    "appointment_confirmation": {
        "title": "Terminbestaetigung",
        "channel": "WhatsApp",
        "category": "Termin",
        "body": "[Anrede]\nIhr Termin im [Salonname] ist bestaetigt:\n[Terminzeile]\n\nWir freuen uns auf Sie.\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "appointment_reminder": {
        "title": "Terminerinnerung",
        "channel": "WhatsApp / E-Mail",
        "category": "Termin",
        "body": "[Anrede]\nwir erinnern freundlich an Ihren Termin im [Salonname]:\n[Terminzeile]\n\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "appointment_change": {
        "title": "Terminaenderung",
        "channel": "WhatsApp",
        "category": "Termin",
        "body": "[Anrede]\nIhr Termin im [Salonname] wurde geaendert:\nNeuer Termin: [Datum] um [Uhrzeit].\n\nFalls etwas nicht passt, melden Sie sich gerne bei uns.\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "appointment_cancellation": {
        "title": "Terminabsage",
        "channel": "WhatsApp",
        "category": "Termin",
        "body": "[Anrede]\nIhr Termin im [Salonname] am [Datum] um [Uhrzeit] wurde abgesagt.\n\nBei Fragen melden Sie sich gerne bei uns.\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "birthday_message": {
        "title": "Geburtstag",
        "channel": "WhatsApp / E-Mail",
        "category": "Geburtstag",
        "body": "Liebe/r [Name],\ndas Team von [Salonname] wuenscht Ihnen alles Gute zum Geburtstag.\n\nAls kleines Geschenk erhalten Sie 10 % auf Ihren naechsten Besuch.\n\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "callback_request": {
        "title": "Rueckrufbitte",
        "channel": "WhatsApp",
        "category": "Service",
        "body": "[Anrede]\nhier ist [Salonname]. Wir wollten Sie kurz erreichen.\nBitte melden Sie sich gerne zurueck, wenn es Ihnen passt.\n\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "general_message": {
        "title": "Allgemeine Nachricht",
        "channel": "WhatsApp",
        "category": "Service",
        "body": "[Anrede]\nhier ist [Salonname]. Wir melden uns kurz bei Ihnen.\nWenn Sie Fragen haben, erreichen Sie uns direkt im Salon.\n\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
    "review_request": {
        "title": "Bewertungsbitte",
        "channel": "WhatsApp",
        "category": "Service",
        "body": "[Anrede]\nvielen Dank fuer Ihren Besuch bei [Salonname].\nWenn Sie zufrieden waren, freuen wir uns sehr ueber eine Google-Bewertung.\n[Bewertungslink]\n\nLiebe Gruesse\nIhr Team von Salon Karola",
    },
}


def _message_name(customer):
    if customer is None:
        return ""
    first_name = ((customer["_firstname"] if "_firstname" in customer.keys() else "") or "").strip()
    last_name = ((customer["_name"] if "_name" in customer.keys() else "") or "").strip()
    return f"{first_name} {last_name}".strip()


def _message_first_name(customer):
    if customer is None:
        return ""
    return ((customer["_firstname"] if "_firstname" in customer.keys() else "") or "").strip()


def _message_salutation(customer):
    name = _message_name(customer)
    return f"Hallo {name}," if name else "Hallo,"


def _message_date_time(appointment=None):
    if not appointment:
        return "", "", ""
    appointment_at = ""
    try:
        appointment_at = (appointment.get("appointment_at") or "").strip()
    except Exception:
        appointment_at = (appointment["appointment_at"] or "").strip() if "appointment_at" in appointment.keys() else ""
    if not appointment_at:
        return "", "", ""
    try:
        dt_value = datetime.fromisoformat(appointment_at)
        return dt_value.strftime("%d.%m.%Y"), dt_value.strftime("%H:%M"), dt_value.strftime("%d.%m.%Y um %H:%M")
    except Exception:
        return "", "", appointment_at


def _message_service_label(appointment=None):
    if not appointment:
        return ""
    try:
        return (appointment.get("service_summary") or appointment.get("title") or "").strip()
    except Exception:
        return ""


def _message_staff_label(appointment=None):
    if not appointment:
        return ""
    try:
        return staff_display_name(appointment.get("staff_name"))
    except Exception:
        return ""


def _message_review_link():
    return (os.getenv("GOOGLE_REVIEW_URL") or get_setting("communication:review_link", "") or "").strip()


def _message_context(customer=None, appointment=None, extra=None):
    date_value, time_value, date_time_value = _message_date_time(appointment)
    if date_value and time_value:
        appointment_line = f"{date_value} um {time_value}."
    elif date_time_value:
        appointment_line = f"{date_time_value}."
    else:
        appointment_line = "Bitte melden Sie sich bei Fragen direkt im Salon."
    context = {
        "Anrede": _message_salutation(customer),
        "Name": _message_name(customer),
        "Vorname": _message_first_name(customer),
        "Datum": date_value,
        "Uhrzeit": time_value,
        "Leistung": _message_service_label(appointment),
        "Mitarbeiterin": _message_staff_label(appointment),
        "Salonname": "Salon Karola",
        "Bewertungslink": _message_review_link(),
        "Terminzeile": appointment_line,
    }
    if extra:
        for key, value in extra.items():
            context[str(key)] = "" if value is None else str(value)
    return context


def apply_message_template(template_text, customer=None, appointment=None, extra=None):
    text = (template_text or "").strip()
    if not text:
        return ""
    context = _message_context(customer=customer, appointment=appointment, extra=extra)
    replacements = {}
    for key, value in context.items():
        clean = (value or "").strip()
        replacements[f"[{key}]"] = clean
        replacements[f"{{{key}}}"] = clean
        replacements[f"{{{key.lower()}}}"] = clean
    for needle, replacement in replacements.items():
        text = text.replace(needle, replacement)
    text = re.sub(r"\[(Name|Vorname|Datum|Uhrzeit|Leistung|Mitarbeiterin|Salonname|Bewertungslink|Terminzeile|Anrede)\]", "", text)
    text = re.sub(r"\{(name|vorname|datum|uhrzeit|leistung|mitarbeiterin|salonname|bewertungslink|terminzeile|anrede)\}", "", text)
    text = text.replace("Hallo ,", "Hallo,")
    text = re.sub(r"\s+um\s+\.", ".", text)
    text = re.sub(r"\s+am\s+\.", ".", text)
    text = re.sub(r":\s*\.", ".", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return text.strip()


def communication_template_text(template_id, customer=None, appointment=None, extra=None):
    template = COMMUNICATION_TEMPLATE_CATALOG.get(template_id) or {}
    return apply_message_template(template.get("body", ""), customer=customer, appointment=appointment, extra=extra)




def mail_template_defaults():
    return {
        "birthdate": (
            "Salon Karola wuenscht alles Gute zum Geburtstag, {vorname}",
            "Liebe/r {name},\n\n"
            "das Team von Salon Karola wuenscht Ihnen alles Gute zum Geburtstag.\n\n"
            "Als kleines Geschenk erhalten Sie 10 % auf Ihren naechsten Besuch.\n\n"
            "Liebe Gruesse\n"
            "Ihr Team von Salon Karola",
        ),
        "appointment": (
            "Terminerinnerung Salon Karola",
            "Hallo {name},\n\n"
            "wir erinnern freundlich an Ihren Termin im Salon Karola:\n"
            "{termin}\n\n"
            "Liebe Gruesse\n"
            "Ihr Team von Salon Karola",
        ),
    }


def sync_default_mail_templates(conn):
    defaults = mail_template_defaults()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS _MailTemplates (
            id TEXT PRIMARY KEY,
            subject TEXT NOT NULL,
            body TEXT NOT NULL
        )
        """
    )
    for template_id, values in defaults.items():
        row = conn.execute("SELECT subject, body FROM _MailTemplates WHERE id = ? LIMIT 1", (template_id,)).fetchone()
        if not row:
            conn.execute(
                "INSERT INTO _MailTemplates(id, subject, body) VALUES (?, ?, ?)",
                (template_id, values[0], values[1]),
            )
            continue
        subject = (row[0] or "").strip()
        body = (row[1] or "").strip()
        if not subject and not body:
            conn.execute("UPDATE _MailTemplates SET subject = ?, body = ? WHERE id = ?", (values[0], values[1], template_id))
    # Existing saved templates are future-facing content, not appointment history.
    conn.execute("UPDATE _MailTemplates SET body = REPLACE(body, 'Jessi & Ute', 'Ihr Team von Salon Karola') WHERE body LIKE '%Jessi & Ute%'")


def render_template_text(template_id, customer, appointment=None):
    defaults = mail_template_defaults()
    if template_id not in defaults:
        raise KeyError(f"Unbekannte Vorlage: {template_id}")

    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        template = conn.execute("SELECT subject, body FROM _MailTemplates WHERE id = ?", (template_id,)).fetchone()

    subject, body = defaults[template_id]
    if template:
        subject = (template["subject"] or "").strip() or subject
        body = (template["body"] or "").strip() or body

    context = _message_context(customer=customer, appointment=appointment)
    context["termin"] = context.get("Terminzeile", "").rstrip(".")
    context["email"] = ((customer["_mail"] if customer is not None and "_mail" in customer.keys() else "") or "").strip()
    context["telefon"] = customer_phone(customer) if customer is not None else ""
    context["nachname"] = ((customer["_name"] if customer is not None and "_name" in customer.keys() else "") or "").strip()
    subject = apply_message_template(subject, customer=customer, appointment=appointment, extra=context)
    body = apply_message_template(body, customer=customer, appointment=appointment, extra=context)
    return subject, body


def log_email(customer_id, email_type, subject, body, recipient, status, error_message=None):
    body_preview = (body or "").strip()
    if len(body_preview) > 280:
        body_preview = body_preview[:277].rstrip() + "..."
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO email_log(customer_id, email_type, subject, body, recipient, sent_at, status, error_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                customer_id,
                email_type,
                subject,
                body_preview,
                recipient,
                local_wall_now(APP_TIMEZONE).isoformat(timespec="seconds"),
                status,
                error_message,
            ),
        )
        conn.commit()


def delivery_already_sent_today(message_type, customer_id=None, recipient="", subject=""):
    recipient = (recipient or "").strip()
    subject = (subject or "").strip()
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            """
            SELECT 1
            FROM email_log
            WHERE email_type = ?
              AND (? IS NULL OR customer_id = ?)
              AND recipient = ?
              AND (? = '' OR subject = ?)
              AND status = 'sent'
              AND substr(sent_at, 1, 10) = ?
            LIMIT 1
            """,
            (message_type, customer_id, customer_id, recipient, subject, subject,
             local_wall_now(APP_TIMEZONE).date().isoformat()),
        ).fetchone()
    return row is not None


def email_already_sent_today(email_type, customer_id=None, recipient="", subject=""):
    return delivery_already_sent_today(email_type, customer_id=customer_id, recipient=recipient, subject=subject)


def safe_count(query, params=()):
    try:
        row = get_db().execute(query, params).fetchone()
        if row is None:
            return 0
        return int(row[0] or 0)
    except Exception as exc:
        try:
            set_setting("dashboard:last_safe_count_error", f"{query} | {exc}")
        except Exception:
            pass
        return 0


def normalized_phone_number(raw_value):
    raw_value = (raw_value or "").strip()
    if not raw_value:
        return ""
    keep = []
    for idx, ch in enumerate(raw_value):
        if ch.isdigit():
            keep.append(ch)
        elif ch == "+" and idx == 0:
            keep.append(ch)
    number = "".join(keep)
    if number.startswith("00"):
        number = "+" + number[2:]
    elif number.startswith("0"):
        number = "+49" + number[1:]
    elif number and not number.startswith("+"):
        number = "+" + number
    digits_only = "".join(ch for ch in number if ch.isdigit())
    if len(digits_only) < 7:
        return ""
    return number


def phone_href(value):
    number = normalized_phone_number(value)
    return f"tel:{number}" if number else ""


def customer_phone_match_key(raw_value):
    normalized = normalized_phone_number(raw_value)
    source = normalized or (raw_value or "")
    return "".join(ch for ch in source if ch.isdigit())


def clean_public_text(value, max_length):
    value = re.sub(r"\s+", " ", (value or "").strip())
    return value[:max_length]


def clean_public_multiline(value, max_length):
    value = (value or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    value = re.sub(r"\n{3,}", "\n\n", value)
    return value[:max_length]


def clean_customer_phone(value):
    value = re.sub(r"[^0-9+() /.-]", "", (value or "").strip())
    value = re.sub(r"\s+", " ", value)
    return value[:80]


def public_client_key():
    forwarded_for = (request.headers.get("X-Forwarded-For") or "").split(",", 1)[0].strip()
    return forwarded_for or request.remote_addr or "unknown"


def public_qr_rate_limited():
    now = datetime.now()
    cutoff = now - timedelta(seconds=QR_CUSTOMER_RATE_LIMIT_WINDOW_SECONDS)
    client_key = public_client_key()
    recent = [stamp for stamp in QR_CUSTOMER_RATE_LIMIT.get(client_key, []) if stamp >= cutoff]
    if len(recent) >= QR_CUSTOMER_RATE_LIMIT_MAX_POSTS:
        QR_CUSTOMER_RATE_LIMIT[client_key] = recent
        return True
    recent.append(now)
    QR_CUSTOMER_RATE_LIMIT[client_key] = recent
    return False


def find_customer_by_phone_key(db, phone_key):
    if not phone_key:
        return None
    phone_column = customer_personal_phone_column()
    rows = db.execute(
        f"""
        SELECT _id, _firstname, _name, Customer_Mobiltelefon, "{phone_column}" AS personal_phone
        FROM _Customers
        WHERE {visible_customer_condition('_Customers')}
        """
    ).fetchall()
    for row in rows:
        if customer_phone_match_key(row["Customer_Mobiltelefon"]) == phone_key:
            return row
        if customer_phone_match_key(row["personal_phone"]) == phone_key:
            return row
    return None


def qr_name_match_key(value):
    return re.sub(r"\s+", "", (value or "").strip()).casefold()


def qr_customer_name_matches(customer, form_data):
    if not customer:
        return False
    first_matches = qr_name_match_key(customer["_firstname"]) == qr_name_match_key(form_data.get("firstname"))
    name_matches = qr_name_match_key(customer["_name"]) == qr_name_match_key(form_data.get("name"))
    return bool(first_matches and name_matches)


def clean_postal_code(value):
    return re.sub(r"[^0-9A-Za-z -]", "", (value or "").strip())[:20]


def validate_qr_customer_form(form):
    data = {
        "firstname": clean_public_text(form.get("firstname"), 80),
        "name": clean_public_text(form.get("name"), 80),
        "phone": clean_customer_phone(form.get("phone")),
        "mail": clean_public_text(form.get("mail"), 120),
        "birthdate": (form.get("birthdate") or "").strip(),
        "address": clean_public_text(form.get("address"), 160),
        "zip": clean_postal_code(form.get("zip")),
        "city": clean_public_text(form.get("city"), 100),
        "notes": clean_public_multiline(form.get("notes"), 1000),
        "privacy_consent": form.get("privacy_consent") == "yes",
        "whatsapp_contact_allowed": form.get("whatsapp_contact_allowed") == "yes",
        "save_bonuscard_on_device": form.get("save_bonuscard_on_device") == "yes",
    }
    errors = []
    if not data["firstname"]:
        errors.append("Bitte geben Sie Ihren Vornamen ein.")
    if not data["name"]:
        errors.append("Bitte geben Sie Ihren Nachnamen ein.")
    if not data["phone"]:
        errors.append("Bitte geben Sie Ihre Telefonnummer ein.")
    elif len(customer_phone_match_key(data["phone"])) < 7:
        errors.append("Bitte geben Sie eine gueltige Telefonnummer ein.")
    if data["mail"] and not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", data["mail"]):
        errors.append("Bitte geben Sie eine gueltige E-Mail-Adresse ein oder lassen Sie das Feld frei.")
    if data["birthdate"]:
        try:
            datetime.strptime(data["birthdate"], "%Y-%m-%d")
        except ValueError:
            errors.append("Bitte geben Sie ein gueltiges Geburtsdatum ein oder lassen Sie das Feld frei.")
    if data["zip"] and not re.match(r"^[0-9A-Za-z -]{1,20}$", data["zip"]):
        errors.append("Bitte geben Sie eine gueltige Postleitzahl ein oder lassen Sie das Feld frei.")
    if not data["privacy_consent"]:
        errors.append("Bitte bestaetigen Sie die Datenschutz-Einwilligung.")
    return data, errors


def insert_qr_customer(db, data):
    now = datetime.now().isoformat(timespec="seconds")
    phone_column = customer_personal_phone_column()
    values = {
        "_name": data["name"],
        "_firstname": data["firstname"],
        "_mail": data["mail"],
        "_birthdate": data["birthdate"] or None,
        "_notes": data["notes"],
        "Customer_Adresse": data["address"],
        phone_column: data["phone"],
        "Customer_Mobiltelefon": data["phone"],
        "Customer_Postleitzahl": data["zip"],
        "Customer_Stadt": data["city"],
        "created_at": now,
        "source": "qr_form",
        "created_via": "QR Kundenkarte",
        "privacy_consent_at": now,
        "whatsapp_contact_allowed": 1 if data["whatsapp_contact_allowed"] else 0,
    }
    existing_columns = customer_columns()
    columns = [column for column in values if column in existing_columns]
    placeholders = ", ".join("?" for _ in columns)
    quoted_columns = ", ".join(f'"{column}"' for column in columns)
    cur = db.execute(
        f"INSERT INTO _Customers({quoted_columns}) VALUES ({placeholders})",
        [values[column] for column in columns],
    )
    ensure_customer_bonus_card(db, cur.lastrowid)
    return cur.lastrowid


def update_qr_customer_address(db, customer_id, data):
    values = {
        "Customer_Adresse": data.get("address", ""),
        "Customer_Postleitzahl": data.get("zip", ""),
        "Customer_Stadt": data.get("city", ""),
    }
    existing_columns = customer_columns()
    assignments = []
    params = []
    for column, value in values.items():
        if column in existing_columns and value:
            assignments.append(f'"{column}" = ?')
            params.append(value)
    if not assignments:
        return False
    params.append(customer_id)
    db.execute(
        f"UPDATE _Customers SET {', '.join(assignments)} WHERE _id = ?",
        params,
    )
    return True


def whatsapp_link(customer, text=None):
    number = normalized_phone_number(customer_phone(customer)).replace("+", "")
    if not number:
        return ""
    text = (text or communication_template_text("general_message", customer=customer)).strip()
    if not text:
        text = "Hallo, hier ist Salon Karola."
    return f"https://wa.me/{number}?text={quote(text)}"


def appointment_whatsapp_text(customer, appointment):
    return communication_template_text("appointment_reminder", customer=customer, appointment=appointment)




def get_automation_status():
    job = scheduler.get_job("automation_loop") if scheduler.running else None
    now = datetime.now(ZoneInfo(APP_TIMEZONE))
    recorded_next = _parse_dt_safe(get_setting("automation:scheduler_next_run_at"))
    local_next = job.next_run_time if job and job.next_run_time else None
    # A forked web worker can inherit a running scheduler with a frozen job.
    # Prefer the next fire time recorded by the process that submitted the job.
    if recorded_next and recorded_next.tzinfo and recorded_next > now:
        next_run = recorded_next
    elif local_next and local_next > now:
        next_run = local_next
    else:
        next_run = None
    owner_pid = get_setting("automation:scheduler_owner_pid")
    return {
        "last_run_at": get_setting("automation:last_run_at"),
        "last_run_summary": get_setting("automation:last_run_summary"),
        "last_run_error": get_setting("automation:last_run_error"),
        "scheduler_interval_minutes": get_setting("automation:scheduler_interval_minutes", "15") or "15",
        "scheduler_running": bool(scheduler.running and job),
        "next_run_at": next_run.isoformat(timespec="seconds") if next_run else "",
        "scheduler_owner_pid": owner_pid,
        "scheduler_view_pid": str(os.getpid()),
        "sending_permitted": automatic_sending_allowed(),
        "birthday_sending_permitted": automatic_sending_allowed("birthday"),
        "reminder_sending_permitted": automatic_sending_allowed("reminder"),
    }


def comeback_whatsapp_text(customer):
    return communication_template_text("callback_request", customer=customer)


def _get_app_setting(key, default=""):
    try:
        return get_setting(key, default)
    except Exception:
        return default


def _ensure_vapid_keys():
    return "", ""
    public_key = (os.getenv("VAPID_PUBLIC_KEY") or _get_app_setting("push:vapid_public_key", "")).strip()
    private_key = (os.getenv("VAPID_PRIVATE_KEY") or _get_app_setting("push:vapid_private_key", "")).strip()
    if public_key and private_key:
        return public_key, private_key

    try:
        private_obj = ec.generate_private_key(ec.SECP256R1())
        private_numbers = private_obj.private_numbers()
        private_bytes = private_numbers.private_value.to_bytes(32, "big")
        public_bytes = private_obj.public_key().public_bytes(
            encoding=serialization.Encoding.X962,
            format=serialization.PublicFormat.UncompressedPoint,
        )
        public_key = _b64url_encode(public_bytes)
        private_key = _b64url_encode(private_bytes)
        set_setting("push:vapid_public_key", public_key)
        set_setting("push:vapid_private_key", private_key)
        set_setting("push:vapid_generated_at", datetime.now().isoformat(timespec="seconds"))
        return public_key, private_key
    except Exception:
        return public_key, private_key


def _b64url_encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(value):
    value = (value or "").strip()
    padding = "=" * ((4 - len(value) % 4) % 4)
    return base64.urlsafe_b64decode((value + padding).encode("ascii"))


def _normalize_vapid_public_key(value):
    return ""
    raw_value = (value or "").strip()
    if not raw_value:
        return ""
    if re.fullmatch(r"[0-9a-fA-F]+", raw_value) and len(raw_value) % 2 == 0:
        try:
            raw = bytes.fromhex(raw_value)
            if len(raw) == 65 and raw[0] == 4:
                return _b64url_encode(raw)
        except Exception:
            pass
    try:
        raw = _b64url_decode(raw_value)
        if len(raw) == 65 and raw[0] == 4:
            return _b64url_encode(raw)
    except Exception:
        pass
    return raw_value


def _normalize_vapid_private_key(value):
    return ""
    raw_value = (value or "").strip()
    if not raw_value:
        return ""
    if re.fullmatch(r"\d+", raw_value):
        try:
            number = int(raw_value)
            raw = number.to_bytes(max(32, (number.bit_length() + 7) // 8), "big")
            if len(raw) > 32:
                raw = raw[-32:]
            return _b64url_encode(raw.rjust(32, b"\x00"))
        except Exception:
            pass
    if re.fullmatch(r"[0-9a-fA-F]+", raw_value) and len(raw_value) % 2 == 0:
        try:
            raw = bytes.fromhex(raw_value)
            if len(raw) == 32:
                return _b64url_encode(raw)
            if len(raw) > 32:
                return _b64url_encode(raw)
        except Exception:
            pass
    return raw_value


def vapid_ready():
    return False
    public_key, private_key = _ensure_vapid_keys()
    return bool(_normalize_vapid_public_key(public_key) and _normalize_vapid_private_key(private_key) and webpush)


def vapid_public_key():
    return ""
    public_key, _ = _ensure_vapid_keys()
    return _normalize_vapid_public_key(public_key)


def vapid_private_key():
    return ""
    _, private_key = _ensure_vapid_keys()
    return _normalize_vapid_private_key(private_key)


FCM_SCOPES = ["https://www.googleapis.com/auth/firebase.messaging"]


def _json_file_if_exists(path):
    try:
        file_path = Path(path)
        if file_path.exists():
            return json.loads(file_path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return None


def firebase_service_account_info():
    return None
    env_project_id = (os.getenv("FIREBASE_PROJECT_ID") or "").strip()
    env_client_email = (os.getenv("FIREBASE_CLIENT_EMAIL") or "").strip()
    env_private_key = (os.getenv("FIREBASE_PRIVATE_KEY") or "").strip()
    if env_project_id and env_client_email and env_private_key:
        return {
            "type": "service_account",
            "project_id": env_project_id,
            "private_key_id": (os.getenv("FIREBASE_PRIVATE_KEY_ID") or "").strip(),
            "private_key": env_private_key.replace("\\n", "\n"),
            "client_email": env_client_email,
            "client_id": (os.getenv("FIREBASE_CLIENT_ID") or "").strip(),
            "token_uri": "https://oauth2.googleapis.com/token",
        }

    raw_json = (os.getenv("FIREBASE_SERVICE_ACCOUNT_JSON") or "").strip()
    if raw_json:
        try:
            return json.loads(raw_json)
        except Exception:
            pass
    raw_b64 = (os.getenv("FIREBASE_SERVICE_ACCOUNT_B64") or "").strip()
    if raw_b64:
        try:
            return json.loads(base64.b64decode(raw_b64).decode("utf-8"))
        except Exception:
            pass
    file_path = (os.getenv("FIREBASE_SERVICE_ACCOUNT_FILE") or "").strip()
    if file_path:
        info = _json_file_if_exists(file_path)
        if info:
            return info
    info = _json_file_if_exists(BASE_DIR / "firebase-service-account.json")
    if info:
        return info
    return None


def firebase_project_id():
    return ""
    explicit = (os.getenv("FIREBASE_PROJECT_ID") or "").strip()
    if explicit:
        return explicit
    service_info = firebase_service_account_info() or {}
    if service_info.get("project_id"):
        return str(service_info.get("project_id")).strip()
    google_services = _json_file_if_exists(BASE_DIR / "android" / "app" / "google-services.json") or {}
    project_info = google_services.get("project_info") or {}
    if project_info.get("project_id"):
        return str(project_info.get("project_id")).strip()
    return ""


def fcm_ready():
    return False
    if not ENABLE_PUSH or not ENABLE_FIREBASE:
        return False
    return bool(firebase_project_id() and firebase_service_account_info() and GoogleAuthRequest and service_account)


def push_delivery_ready():
    return False
    if not ENABLE_PUSH:
        return False
    return bool(vapid_ready() or fcm_ready())


def fcm_access_token():
    raise RuntimeError("Push-Benachrichtigungen sind nicht Bestandteil dieser App.")


def _push_provider(row):
    provider = ((row["provider"] if "provider" in row.keys() else "") or "").strip().lower()
    if provider:
        return provider
    endpoint = ((row["endpoint"] if "endpoint" in row.keys() else "") or "").strip().lower()
    if endpoint.startswith("fcm:"):
        return "fcm"
    return "webpush"


def fcm_send_to_token(device_token, title, body, url="/calendar"):
    project_id = firebase_project_id()
    if not project_id:
        raise RuntimeError("Firebase Projekt-ID fehlt.")
    access_token = fcm_access_token()
    response = requests.post(
        f"https://fcm.googleapis.com/v1/projects/{project_id}/messages:send",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json; charset=UTF-8",
        },
        json={
            "message": {
                "token": device_token,
                "notification": {"title": title, "body": body},
                "data": {
                    "title": title,
                    "body": body,
                    "url": url,
                },
                "android": {
                    "priority": "high",
                    "notification": {
                        "channel_id": "salon_karola_default",
                        "click_action": "OPEN_ACTIVITY_1",
                    },
                },
            }
        },
        timeout=30,
    )
    if response.status_code >= 400:
        raise RuntimeError(f"FCM Fehler: HTTP {response.status_code} {response.text}")
    return response.json() if response.text else {"ok": True}


def _push_device_label(row):
    label = (row["device_name"] if "device_name" in row.keys() else "") or ""
    if label.strip():
        return label.strip()
    user_agent = (row["user_agent"] if "user_agent" in row.keys() else "") or ""
    user_agent_l = user_agent.lower()
    if "iphone" in user_agent_l:
        return "iPhone"
    if "ipad" in user_agent_l:
        return "iPad"
    if "android" in user_agent_l:
        return "Android-Gerät"
    if "windows" in user_agent_l:
        return "Windows-Gerät"
    return "Gerät"


def _touch_push_subscription(subscription_id, **values):
    if not values:
        return
    db = get_db()
    columns = []
    params = []
    for key, value in values.items():
        columns.append(f"{key} = ?")
        params.append(value)
    params.append(subscription_id)
    db.execute(f"UPDATE push_subscriptions SET {', '.join(columns)} WHERE id = ?", params)
    db.commit()


def push_devices_for_staff(staff_name=None):
    return []
    db = get_db()
    active_staff = get_staff_members(db)
    params = []
    query = "SELECT * FROM push_subscriptions"
    if staff_name in active_staff:
        query += " WHERE staff_name = ?"
        params.append(staff_name)
    query += " ORDER BY staff_name ASC, COALESCE(last_success_at, last_seen_at, updated_at, created_at) DESC"
    rows = db.execute(query, params).fetchall()
    items = []
    for row in rows:
        items.append({
            "id": row["id"],
            "staff_name": staff_display_name(row["staff_name"], default=DEFAULT_STAFF),
            "device_name": _push_device_label(row),
            "user_agent": (row["user_agent"] or "")[:180],
            "created_at": row["created_at"] or "",
            "updated_at": row["updated_at"] or "",
            "last_seen_at": row["last_seen_at"] or "",
            "last_success_at": row["last_success_at"] or "",
            "last_test_at": row["last_test_at"] or "",
            "last_error": row["last_error"] or "",
            "fail_count": int(row["fail_count"] or 0),
            "provider": _push_provider(row),
            "endpoint_tail": (row["endpoint"] or "")[-32:],
        })
    return items


def webpush_send_to_subscription_row(row, title, body, url="/calendar"):
    return {"ok": False, "sent": 0, "skipped": 1, "errors": ["Push-Benachrichtigungen sind entfernt."]}
    db = get_db()
    now = datetime.now().isoformat(timespec="seconds")
    try:
        subscription = json.loads(row["subscription_json"])
        webpush(
            subscription_info=subscription,
            data=json.dumps({"title": title, "body": body, "url": url}),
            vapid_private_key=vapid_private_key(),
            vapid_claims={"sub": os.getenv("VAPID_CLAIMS_SUBJECT", "mailto:push@salonkarola.local")},
            ttl=60 * 60 * 6,
        )
        _touch_push_subscription(
            row["id"],
            last_success_at=now,
            last_error="",
            fail_count=0,
            updated_at=now,
            last_seen_at=now,
        )
        return {"ok": True, "sent": 1, "skipped": 0, "errors": []}
    except WebPushException as exc:
        status_code = getattr(getattr(exc, "response", None), "status_code", None)
        error_text = str(exc)
        mismatch = status_code == 403 and ("vapid" in error_text.lower() and "credential" in error_text.lower())
        if status_code in (404, 410) or mismatch:
            db.execute("DELETE FROM push_subscriptions WHERE id = ?", (row["id"],))
            db.commit()
            if mismatch:
                return {"ok": False, "sent": 0, "skipped": 1, "errors": ["Gerät war mit alten Push-Schlüsseln registriert und wurde entfernt. Bitte Push auf diesem Gerät neu aktivieren."]}
            return {"ok": False, "sent": 0, "skipped": 1, "errors": ["Gerät war nicht mehr gültig und wurde entfernt."]}
        fail_count = int(row["fail_count"] or 0) + 1
        _touch_push_subscription(
            row["id"],
            last_error=error_text[:500],
            fail_count=fail_count,
            updated_at=now,
        )
        return {"ok": False, "sent": 0, "skipped": 0, "errors": [error_text]}
    except Exception as exc:
        fail_count = int(row["fail_count"] or 0) + 1
        _touch_push_subscription(
            row["id"],
            last_error=str(exc)[:500],
            fail_count=fail_count,
            updated_at=now,
        )
        return {"ok": False, "sent": 0, "skipped": 0, "errors": [str(exc)]}


def fcm_send_to_subscription_row(row, title, body, url="/calendar"):
    return {"ok": False, "sent": 0, "skipped": 1, "errors": ["Push-Benachrichtigungen sind entfernt."]}
    db = get_db()
    now = datetime.now().isoformat(timespec="seconds")
    try:
        payload = json.loads(row["subscription_json"])
        token = (payload.get("token") or "").strip()
        if not token:
            raise RuntimeError("FCM-Token fehlt in der Registrierung.")
        fcm_send_to_token(token, title, body, url)
        _touch_push_subscription(
            row["id"],
            last_success_at=now,
            last_error="",
            fail_count=0,
            updated_at=now,
            last_seen_at=now,
        )
        return {"ok": True, "sent": 1, "skipped": 0, "errors": []}
    except Exception as exc:
        error_text = str(exc)
        normalized = error_text.upper()
        if "UNREGISTERED" in normalized or "REGISTRATION_TOKEN_NOT_REGISTERED" in normalized or "NOT_FOUND" in normalized:
            db.execute("DELETE FROM push_subscriptions WHERE id = ?", (row["id"],))
            db.commit()
            return {"ok": False, "sent": 0, "skipped": 1, "errors": ["Android-App war nicht mehr gueltig registriert und wurde entfernt. Bitte Push in der App neu aktivieren."]}
        fail_count = int(row["fail_count"] or 0) + 1
        _touch_push_subscription(
            row["id"],
            last_error=error_text[:500],
            fail_count=fail_count,
            updated_at=now,
        )
        return {"ok": False, "sent": 0, "skipped": 0, "errors": [error_text]}


def send_push_to_subscription_row(row, title, body, url="/calendar"):
    return {"ok": False, "sent": 0, "skipped": 1, "errors": ["Push-Benachrichtigungen sind entfernt."]}
    provider = _push_provider(row)
    if provider == "fcm":
        if not fcm_ready():
            return {"ok": False, "sent": 0, "skipped": 0, "errors": ["FCM ist serverseitig noch nicht konfiguriert."]}
        return fcm_send_to_subscription_row(row, title, body, url)
    if not vapid_ready():
        return {"ok": False, "sent": 0, "skipped": 0, "errors": ["VAPID ist serverseitig noch nicht konfiguriert."]}
    return webpush_send_to_subscription_row(row, title, body, url)


def webpush_send_to_staff(target_staff, title, body, url="/calendar"):
    return {"sent": 0, "skipped": 0, "errors": []}
    db = get_db()
    rows = db.execute(
        """
        SELECT * FROM push_subscriptions
        WHERE staff_name = ?
        ORDER BY updated_at DESC
        """,
        (target_staff,),
    ).fetchall()

    sent = 0
    skipped = 0
    errors = []
    for row in rows:
        result = send_push_to_subscription_row(row, title, body, url)
        sent += int(result.get("sent") or 0)
        skipped += int(result.get("skipped") or 0)
        errors.extend(result.get("errors") or [])
    return {"sent": sent, "skipped": skipped, "errors": errors}


def webpush_send_to_all_staff(title, body, url="/calendar"):
    return {"sent": 0, "skipped": 0, "errors": []}
    totals = {"sent": 0, "skipped": 0, "errors": []}
    for target_staff in get_staff_members():
        result = webpush_send_to_staff(target_staff, title, body, url)
        totals["sent"] += int(result.get("sent") or 0)
        totals["skipped"] += int(result.get("skipped") or 0)
        totals["errors"].extend(result.get("errors") or [])
    return totals


def _push_birthday_message(customer):
    return {"sent": 0, "skipped": 0, "errors": []}
    first_name = (customer["_firstname"] or "").strip()
    last_name = (customer["_name"] or "").strip()
    customer_name = f"{first_name} {last_name}".strip() or "Kundin"
    return webpush_send_to_all_staff(
        "Heute Geburtstag",
        f"{customer_name} hat heute Geburtstag. Gratulation nicht vergessen.",
        "/"
    )


def _push_appointment_reminder(appt):
    return {"sent": 0, "skipped": 0, "errors": []}
    first_name = (appt["_firstname"] or "").strip()
    last_name = (appt["_name"] or "").strip()
    customer_name = f"{first_name} {last_name}".strip() or "Kundin"
    staff_name = (appt["staff_name"] or DEFAULT_STAFF).strip() or DEFAULT_STAFF
    try:
        when_label = datetime.fromisoformat(str(appt["appointment_at"])).strftime("%d.%m.%Y um %H:%M")
    except Exception:
        when_label = str(appt["appointment_at"])
    return webpush_send_to_staff(
        staff_name,
        "Termin-Erinnerung",
        f"{customer_name} • {appt['title']} • {when_label}",
        "/calendar?view=day"
    )


def notify_other_staff_for_appointment(customer_id, title, appointment_at, staff_name, actor_name, manual_name=""):
    return {"sent": 0, "skipped": 0, "errors": []}

    actor = _normalize_staff_name(actor_name or staff_name, default=DEFAULT_STAFF)
    targets = other_staff_members(actor)
    customer_name = (manual_name or "").strip()
    if customer_id:
        customer = get_db().execute(
            "SELECT _firstname, _name FROM _Customers WHERE _id = ?",
            (customer_id,),
        ).fetchone()
        if customer:
            customer_name = f"{customer['_firstname'] or ''} {customer['_name'] or ''}".strip() or customer_name
    if not customer_name:
        customer_name = "Kundin"
    try:
        when_label = datetime.fromisoformat(str(appointment_at)).strftime("%d.%m.%Y um %H:%M")
    except Exception:
        when_label = str(appointment_at)

    push_title = f"Neuer Termin von {actor}"
    push_body = f"{customer_name} - {title} - {when_label} - zustaendig: {staff_name}"
    totals = {"sent": 0, "skipped": 0, "errors": []}
    for target in targets:
        result = webpush_send_to_staff(target, push_title, push_body, "/calendar?view=day")
        totals["sent"] += int(result.get("sent") or 0)
        totals["skipped"] += int(result.get("skipped") or 0)
        totals["errors"].extend(result.get("errors") or [])
    return totals


def opening_hours_for_date(date_obj):
    # Fallback-Öffnungszeiten:
    # Dienstag-Freitag 09:00-18:00, Samstag 08:00-13:00, Montag/Sonntag geschlossen.
    if date_obj.weekday() in {1, 2, 3, 4}:
        return ("09:00", "18:00")
    if date_obj.weekday() == 5:
        return ("08:00", "13:00")
    return None


def build_day_timeline(selected_date, staff="Alle"):
    hours = opening_hours_for_date(selected_date)
    if not hours:
        return {"open": False, "slots": [], "open_label": "Sonntag geschlossen"}

    start_str, end_str = hours
    start_dt = datetime.fromisoformat(f"{selected_date.isoformat()}T{start_str}")
    end_dt = datetime.fromisoformat(f"{selected_date.isoformat()}T{end_str}")
    rows = _fetch_calendar_appointments(start_dt.replace(hour=0, minute=0), end_dt + timedelta(minutes=30), staff)

    slots = []
    pointer = start_dt
    while pointer <= end_dt:
        slot_end = pointer + timedelta(minutes=15)
        slot_items = []
        for row in rows:
            try:
                appt_dt = datetime.fromisoformat(str(row["appointment_at"]))
            except Exception:
                continue
            active_minutes = rounded_duration(row["duration_minutes"] if "duration_minutes" in row.keys() else 30, default=30, minimum=15)
            processing_minutes = rounded_duration(row["processing_minutes"] if "processing_minutes" in row.keys() else 0, default=0, minimum=0)
            active_end = appt_dt + timedelta(minutes=active_minutes)
            processing_end = active_end + timedelta(minutes=processing_minutes)
            phase = None
            if appt_dt < slot_end and active_end > pointer:
                phase = "active"
            elif processing_minutes and active_end < slot_end and processing_end > pointer:
                phase = "processing"
            elif processing_minutes and active_end == pointer and processing_end > pointer:
                phase = "processing"
            if not phase:
                continue
            item = _calendar_event_dict(row).copy()
            item["slot_phase"] = phase
            item["slot_label"] = item.get("service_summary") or item["title"]
            item["duration_label"] = f"{active_minutes} Min aktiv"
            item["processing_label"] = f"{processing_minutes} Min Einwirkzeit" if processing_minutes else ""
            slot_items.append(item)
        slots.append({
            "time": pointer.strftime("%H:%M"),
            "items": slot_items,
            "is_now": datetime.now().date() == selected_date and pointer.strftime("%H:%M") == datetime.now().strftime("%H:%M"),
        })
        pointer += timedelta(minutes=15)

    return {
        "open": True,
        "slots": slots,
        "open_label": f"Geoeffnet: {start_str} - {end_str} Uhr",
    }


def quick_free_slots_for_staff(selected_date, staff_name, limit=6):
    timeline = build_day_timeline(selected_date, staff_name)
    if not timeline.get("open"):
        return []
    free_slots = []
    for slot in timeline.get("slots") or []:
        if slot.get("items"):
            continue
        free_slots.append(slot.get("time") or "")
        if len(free_slots) >= limit:
            break
    return [slot for slot in free_slots if slot]


def parse_whatsapp_bot_date(text):
    try:
        return datetime.fromisoformat((text or "").strip()).date()
    except (TypeError, ValueError):
        pass
    match = re.search(r"\b(\d{1,2})\.(\d{1,2})\.(\d{4})\b", text or "")
    if not match:
        return None
    try:
        selected_date = datetime(int(match.group(3)), int(match.group(2)), int(match.group(1))).date()
    except ValueError:
        return None
    if selected_date < datetime.now().date():
        return None
    return selected_date


def parse_whatsapp_bot_time(text):
    match = re.search(r"\b([01]?\d|2[0-3]):([0-5]\d)\b", text or "")
    if not match:
        return ""
    return f"{int(match.group(1)):02d}:{match.group(2)}"


def whatsapp_bot_staff(db):
    members = staff_members_for_simple_mode(db)
    return members[0] if members else get_default_staff(db)


def whatsapp_bot_available_slots(db, selected_date, staff_name):
    return quick_free_slots_for_staff(selected_date, staff_name, limit=5)


def whatsapp_bot_reply(db, sender_phone, sender_name, message_text, message_id=""):
    text = (message_text or "").strip()
    normalized_text = text.lower()
    now = datetime.now().isoformat(timespec="seconds")
    if normalized_text in {"hilfe", "start", "menü", "menu"}:
        db.execute("DELETE FROM whatsapp_bot_sessions WHERE sender_phone = ?", (sender_phone,))
        return "Hallo! Für eine Terminanfrage schreiben Sie bitte: Termin 18.09.2026"

    session_row = db.execute(
        "SELECT state, requested_date, staff_name FROM whatsapp_bot_sessions WHERE sender_phone = ?",
        (sender_phone,),
    ).fetchone()
    if session_row and session_row["state"] == "warte_auf_uhrzeit":
        requested_date = parse_whatsapp_bot_date(session_row["requested_date"])
        staff_name = session_row["staff_name"] or whatsapp_bot_staff(db)
        selected_time = parse_whatsapp_bot_time(text)
        available_slots = whatsapp_bot_available_slots(db, requested_date, staff_name) if requested_date else []
        if selected_time and selected_time in available_slots:
            cursor = db.execute(
                """
                INSERT OR IGNORE INTO whatsapp_booking_requests(
                    source_message_id, sender_phone, sender_name, requested_date, requested_time,
                    staff_name, service_text, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, '', 'offen', ?, ?)
                """,
                (message_id or None, sender_phone, (sender_name or "").strip()[:120], requested_date.isoformat(), selected_time, staff_name, now, now),
            )
            db.execute("DELETE FROM whatsapp_bot_sessions WHERE sender_phone = ?", (sender_phone,))
            if cursor.rowcount:
                return f"Vielen Dank. Ihre Anfrage für {requested_date.strftime('%d.%m.%Y')} um {selected_time} Uhr ist beim Salon-Team eingegangen. Wir bestätigen sie schnellstmöglich."
            return "Diese Anfrage ist bereits beim Salon-Team eingegangen."
        slots_text = ", ".join(available_slots) or "leider keine passenden Zeiten"
        return f"Diese Uhrzeit ist nicht mehr frei. Verfügbar sind: {slots_text}. Bitte antworten Sie nur mit einer Uhrzeit, z. B. 10:30."

    selected_date = parse_whatsapp_bot_date(text)
    if selected_date and ("termin" in normalized_text or "frei" in normalized_text or "uhr" not in normalized_text):
        staff_name = whatsapp_bot_staff(db)
        available_slots = whatsapp_bot_available_slots(db, selected_date, staff_name)
        if not available_slots:
            return f"Am {selected_date.strftime('%d.%m.%Y')} ist leider keine freie Zeit verfügbar. Bitte nennen Sie ein anderes Datum."
        db.execute(
            """
            INSERT INTO whatsapp_bot_sessions(sender_phone, state, requested_date, staff_name, updated_at)
            VALUES (?, 'warte_auf_uhrzeit', ?, ?, ?)
            ON CONFLICT(sender_phone) DO UPDATE SET state = excluded.state, requested_date = excluded.requested_date,
                staff_name = excluded.staff_name, updated_at = excluded.updated_at
            """,
            (sender_phone, selected_date.isoformat(), staff_name, now),
        )
        return f"Am {selected_date.strftime('%d.%m.%Y')} sind aktuell diese Zeiten frei: {', '.join(available_slots)}. Bitte antworten Sie mit Ihrer Wunschzeit."

    return "Hallo! Gern nehmen wir Ihre Terminanfrage auf. Schreiben Sie bitte zum Beispiel: Termin 18.09.2026"


def meta_webhook_messages(payload):
    for entry in payload.get("entry") or []:
        for change in entry.get("changes") or []:
            value = change.get("value") or {}
            contact_names = {
                str(contact.get("wa_id") or ""): ((contact.get("profile") or {}).get("name") or "")
                for contact in value.get("contacts") or []
            }
            for message in value.get("messages") or []:
                if message.get("type") != "text":
                    continue
                sender_phone = str(message.get("from") or "").strip()
                text = ((message.get("text") or {}).get("body") or "").strip()
                if sender_phone and text:
                    yield sender_phone, contact_names.get(sender_phone, ""), text, str(message.get("id") or "")


def meta_webhook_signature_valid(raw_body):
    app_secret = (os.getenv("WHATSAPP_APP_SECRET") or "").strip()
    signature = (request.headers.get("X-Hub-Signature-256") or "").strip()
    if not app_secret or not signature.startswith("sha256="):
        return False
    expected = "sha256=" + hmac.new(app_secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature, expected)


@app.route("/webhooks/whatsapp", methods=["GET", "POST"])
def whatsapp_bot_webhook():
    verify_token = (os.getenv("WHATSAPP_VERIFY_TOKEN") or "").strip()
    if request.method == "GET":
        if verify_token and request.args.get("hub.mode") == "subscribe" and hmac.compare_digest(request.args.get("hub.verify_token") or "", verify_token):
            return Response(request.args.get("hub.challenge") or "", status=200, mimetype="text/plain")
        return Response("Ungültige WhatsApp-WebHook-Verifikation.", status=403, mimetype="text/plain")

    raw_body = request.get_data(cache=True)
    if not meta_webhook_signature_valid(raw_body):
        return Response("Ungültige WhatsApp-WebHook-Signatur.", status=403, mimetype="text/plain")
    payload = request.get_json(silent=True) or {}
    db = get_db()
    for sender_phone, sender_name, text, message_id in meta_webhook_messages(payload):
        reply = whatsapp_bot_reply(db, sender_phone, sender_name, text, message_id)
        try:
            send_whatsapp_via_meta(sender_phone, reply)
        except Exception as exc:
            app.logger.warning("WhatsApp-Bot-Antwort konnte nicht versendet werden: %s", exc)
    db.commit()
    return jsonify({"ok": True})


@app.route("/online-termin-vorschau")
def online_booking_preview():
    return render_template("online_booking_preview.html")



# ---------- Automated jobs ----------
def automatic_sending_allowed(kind=None):
    permitted = sending_allowed(AUTOMATION_SEND_ENABLED, AUTOMATION_START_DATE,
                                local_wall_now(APP_TIMEZONE).date())
    if kind == "birthday":
        return permitted and AUTOMATION_BIRTHDAY_SEND_ENABLED
    if kind == "reminder":
        return permitted and AUTOMATION_REMINDER_SEND_ENABLED
    return permitted


def run_birthday_job():
    if not automatic_sending_allowed("birthday"):
        return {"ok": False, "checked": 0, "sent": 0, "skipped": 0,
                "errors": 0, "message": "Automatischer Versand ist gesperrt.", "push_sent": 0}
    if not mail_ready():
        return {
            "ok": False,
            "checked": 0,
            "sent": 0,
            "skipped": 0,
            "errors": 0,
            "message": "E-Mail-Versand ist nicht konfiguriert.",
            "push_sent": 0,
        }

    now = local_wall_now(APP_TIMEZONE)
    current_year = now.year

    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        customers = birthday_candidates(conn, now.date())

    checked = 0
    sent = 0
    skipped = 0
    errors = 0
    push_sent = 0

    for customer in customers:
        checked += 1
        mail_key = f"birthday:{customer['_id']}:{current_year}"
        subject, body = render_template_text("birthdate", customer)
        if get_setting(mail_key) or email_already_sent_today("birthday", customer_id=customer["_id"], recipient=customer["_mail"], subject=subject):
            skipped += 1
            continue

        try:
            attempt_id = reserve_delivery(DB_PATH, mail_key, customer["_id"], "birthday",
                                          customer["_mail"], subject, body, local_wall_now(APP_TIMEZONE),
                                          group_key=recipient_day_key("birthday", customer["_mail"], now.date()))
        except Exception:
            app.logger.exception("Geburtstagsreservierung fehlgeschlagen: customer_id=%s", customer["_id"])
            errors += 1
            continue
        if attempt_id is None:
            skipped += 1
            continue
        try:
            send_email(customer["_mail"], subject, body)
        except Exception as exc:
            # A disconnect can occur after SMTP accepted the message. Keep the
            # reservation even on failure; only manual reconciliation can retry.
            finish_delivery(DB_PATH, mail_key, attempt_id, False, local_wall_now(APP_TIMEZONE),
                            error=type(exc).__name__)
            errors += 1
            continue
        finish_delivery(DB_PATH, mail_key, attempt_id, True, local_wall_now(APP_TIMEZONE))
        sent += 1
        try:
            push_result = _push_birthday_message(customer)
            push_sent += int(push_result.get("sent") or 0)
        except Exception:
            app.logger.exception("Geburtstags-Push fehlgeschlagen: customer_id=%s", customer["_id"])

    return {
        "ok": True,
        "checked": checked,
        "sent": sent,
        "skipped": skipped,
        "errors": errors,
        "message": f"Geburtstagslauf: geprüft={checked}, gesendet={sent}, übersprungen={skipped}, Fehler={errors}",
        "push_sent": push_sent,
    }


def run_appointment_job():
    if not automatic_sending_allowed("reminder"):
        return {"ok": False, "checked": 0, "sent": 0, "skipped": 0,
                "errors": 0, "message": "Automatischer Versand ist gesperrt.", "push_sent": 0}
    if not mail_ready():
        return {
            "ok": False,
            "checked": 0,
            "sent": 0,
            "skipped": 0,
            "errors": 0,
            "message": "E-Mail-Versand ist nicht konfiguriert.",
            "push_sent": 0,
        }

    now = local_wall_now(APP_TIMEZONE)

    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        appointments = conn.execute(
            """
            SELECT a.*, c.*,
                   COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
                   COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name,
                   COALESCE(NULLIF(a.manual_email, ''), c._mail) AS _mail
            FROM appointments a
            JOIN _Customers c ON c._id = a.customer_id
            WHERE a.reminder_sent_at IS NULL
            ORDER BY a.appointment_at ASC
            """
        ).fetchall()

        checked = 0
        sent = 0
        skipped = 0
        errors = 0
        push_sent = 0
        seen_day_keys = set()

        for appt in appointments:
            checked += 1
            if not reminder_due(appt["appointment_at"], appt["reminder_hours"],
                                appt["status"], now, APP_TIMEZONE):
                skipped += 1
                continue

            subject, body = render_template_text("appointment", appt, appt)
            reminder_email = (appt["manual_email"] or appt["_mail"] or "").strip()
            if not reminder_email:
                skipped += 1
                continue

            appointment_day = (appt["appointment_at"] or "")[:10]
            dedupe_key = None
            if appt["customer_id"]:
                dedupe_key = f"customer:{appt['customer_id']}:{appointment_day}"
            else:
                contact_key = (appt["manual_email"] or appt["manual_phone"] or "").strip().lower()
                if contact_key:
                    dedupe_key = f"manual:{contact_key}:{appointment_day}"
            if dedupe_key:
                if dedupe_key in seen_day_keys:
                    log_email(appt["customer_id"], "appointment_email", subject, body, reminder_email, "skipped_duplicate", "Duplikat am selben Tag")
                    skipped += 1
                    continue
                seen_day_keys.add(dedupe_key)

            already_sent = delivery_already_sent_today(
                "appointment_email",
                customer_id=appt["customer_id"],
                recipient=reminder_email,
                subject=subject,
            )
            if already_sent:
                skipped += 1
                continue

            mail_key = f"appointment:{appt['id']}"
            try:
                attempt_id = reserve_delivery(DB_PATH, mail_key, appt["customer_id"],
                                              "appointment_email", reminder_email,
                                              subject, body, local_wall_now(APP_TIMEZONE),
                                              group_key=recipient_day_key("appointment_email", reminder_email,
                                                                          now.date()))
            except Exception:
                app.logger.exception("Terminreservierung fehlgeschlagen: appointment_id=%s", appt["id"])
                errors += 1
                continue
            if attempt_id is None:
                skipped += 1
                continue
            try:
                send_email(reminder_email, subject, body)
            except Exception as exc:
                finish_delivery(DB_PATH, mail_key, attempt_id, False, local_wall_now(APP_TIMEZONE),
                                error=type(exc).__name__)
                errors += 1
                continue
            finish_delivery(DB_PATH, mail_key, attempt_id, True, local_wall_now(APP_TIMEZONE),
                            appointment_id=appt["id"])
            sent += 1
            try:
                push_result = _push_appointment_reminder(appt)
                push_sent += int(push_result.get("sent") or 0)
            except Exception:
                app.logger.exception("Termin-Push fehlgeschlagen: appointment_id=%s", appt["id"])

    return {
        "ok": True,
        "checked": checked,
        "sent": sent,
        "skipped": skipped,
        "errors": errors,
        "message": f"Terminerinnerung: geprüft={checked}, gesendet={sent}, übersprungen={skipped}, Fehler={errors}",
        "push_sent": push_sent,
    }


def scheduler_tick():
    started_at = local_wall_now(APP_TIMEZONE).isoformat(timespec="seconds")
    try:
        auto_backup = run_auto_backup_if_due()
        birthday_result = run_birthday_job()
        appointment_result = run_appointment_job()
        summary = (
            f"Geburtstage geprüft: {birthday_result.get('checked', 0)}, Mails: {birthday_result.get('sent', 0)}, "
            f"übersprungen: {birthday_result.get('skipped', 0)}, Fehler: {birthday_result.get('errors', 0)} | "
            f"Termine geprüft: {appointment_result.get('checked', 0)}, Erinnerungen: {appointment_result.get('sent', 0)}, "
            f"übersprungen: {appointment_result.get('skipped', 0)}, Fehler: {appointment_result.get('errors', 0)}"
        )
        if auto_backup:
            summary += f" | Auto-Backup: {auto_backup.name}"
        set_setting("automation:last_run_at", started_at)
        set_setting("automation:last_run_summary", summary)
        set_setting("automation:last_run_error", "")
        return {"ok": True, "summary": summary}
    except Exception as exc:
        set_setting("automation:last_run_at", started_at)
        set_setting("automation:last_run_error", str(exc))
        raise


def _parse_dt_safe(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value))
    except Exception:
        return None


def _appointment_ping_cleanup(db=None):
    conn = db or get_db()
    conn.execute(
        "DELETE FROM appointment_pings WHERE expires_at < ?",
        (datetime.now().isoformat(timespec="seconds"),),
    )


def _appointment_ping_payload(raw_payload, *, db=None):
    conn = db or get_db()
    active_staff = get_staff_members(conn)
    default_staff = get_default_staff(conn)
    payload = dict(raw_payload or {})

    customer_id_raw = str(payload.get("customer_id") or "").strip()
    customer_id = customer_id_raw if customer_id_raw.isdigit() else ""
    if customer_id:
        customer_exists = conn.execute("SELECT 1 FROM _Customers WHERE _id = ? LIMIT 1", (int(customer_id),)).fetchone()
        if not customer_exists:
            customer_id = ""

    selected_services = normalize_service_selection(payload.get("selected_services") or "")
    appointment_at = (payload.get("appointment_at") or "").strip()
    active_until = (payload.get("active_until") or "").strip()
    finish_at = (payload.get("finish_at") or "").strip()
    status = (payload.get("status") or "geplant").strip() or "geplant"
    if status not in {"geplant", "bestaetigt", "erledigt", "nicht erschienen"}:
        status = "geplant"

    staff_name = _normalize_staff_name(payload.get("staff_name"), default=default_staff, db=conn)
    if staff_name not in active_staff:
        staff_name = default_staff

    return {
        "customer_id": customer_id,
        "selected_services": ",".join(selected_services),
        "service_summary": service_summary_from_selection(selected_services),
        "appointment_at": appointment_at if _parse_dt_safe(appointment_at) else "",
        "active_until": active_until if _parse_dt_safe(active_until) else "",
        "finish_at": finish_at if _parse_dt_safe(finish_at) else "",
        "staff_name": staff_name,
        "status": status,
        "reminder_hours": _safe_int(payload.get("reminder_hours"), default=24, minimum=0, maximum=168),
        "notes": (payload.get("notes") or "").strip()[:1000],
        "manual_firstname": (payload.get("manual_firstname") or "").strip()[:80],
        "manual_lastname": (payload.get("manual_lastname") or "").strip()[:80],
        "manual_phone": (payload.get("manual_phone") or "").strip()[:80],
        "manual_email": (payload.get("manual_email") or "").strip()[:120],
        "duration_minutes": _safe_int(payload.get("duration_minutes"), default=30, minimum=15, maximum=480),
        "processing_minutes": _safe_int(payload.get("processing_minutes"), default=0, minimum=0, maximum=480),
    }


def create_appointment_ping(raw_payload, *, created_by="", ttl_minutes=180, db=None):
    conn = db or get_db()
    _appointment_ping_cleanup(conn)
    payload = _appointment_ping_payload(raw_payload, db=conn)
    token = secrets.token_urlsafe(9)
    created_at = datetime.now()
    expires_at = created_at + timedelta(minutes=max(10, ttl_minutes))
    conn.execute(
        """
        INSERT INTO appointment_pings(token, payload_json, created_at, expires_at, created_by)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            token,
            json.dumps(payload, ensure_ascii=True),
            created_at.isoformat(timespec="seconds"),
            expires_at.isoformat(timespec="seconds"),
            (created_by or "").strip()[:80],
        ),
    )
    return {
        "token": token,
        "payload": payload,
        "created_at": created_at.isoformat(timespec="seconds"),
        "expires_at": expires_at.isoformat(timespec="seconds"),
    }


def get_appointment_ping(token, *, mark_used=False, db=None):
    conn = db or get_db()
    _appointment_ping_cleanup(conn)
    token = (token or "").strip()
    if not token:
        return None
    row = conn.execute(
        """
        SELECT token, payload_json, created_at, expires_at, created_by, used_at
        FROM appointment_pings
        WHERE token = ?
        LIMIT 1
        """,
        (token,),
    ).fetchone()
    if not row:
        return None
    try:
        expires_at = datetime.fromisoformat(str(row["expires_at"]))
    except Exception:
        return None
    if expires_at < datetime.now():
        conn.execute("DELETE FROM appointment_pings WHERE token = ?", (token,))
        return None
    if mark_used and not row["used_at"]:
        conn.execute(
            "UPDATE appointment_pings SET used_at = ? WHERE token = ?",
            (datetime.now().isoformat(timespec="seconds"), token),
        )
    try:
        payload = json.loads(row["payload_json"] or "{}")
    except Exception:
        payload = {}
    return {
        "token": row["token"],
        "payload": _appointment_ping_payload(payload, db=conn),
        "created_at": row["created_at"],
        "expires_at": row["expires_at"],
        "created_by": row["created_by"] or "",
        "used_at": row["used_at"] or "",
    }


def _normalize_staff_name(value, default=DEFAULT_STAFF, db=None):
    staff_options = get_staff_options(db)
    fallback = default if default in staff_options else get_default_staff(db)
    value = (value or fallback or get_default_staff(db)).strip()
    return value if value in staff_options else fallback


def other_staff_members(current_staff, db=None):
    staff_members = get_staff_members(db)
    normalized = _normalize_staff_name(current_staff, default=get_default_staff(db), db=db)
    if normalized == "Alle":
        return list(staff_members)
    return [name for name in staff_members if name != normalized]


def _safe_int(value, default=0, minimum=None, maximum=None):
    try:
        result = int(value)
    except Exception:
        result = default
    if minimum is not None:
        result = max(minimum, result)
    if maximum is not None:
        result = min(maximum, result)
    return result


def run_automation_if_due(force=False):
    now = local_wall_now(APP_TIMEZONE)
    last_run = _parse_dt_safe(get_setting("automation:last_run_at"))
    if not force and last_run and (now - last_run).total_seconds() < AUTOMATION_MIN_INTERVAL_SECONDS:
        return {"ok": True, "skipped": True}
    if not acquire_automation_lock(ttl_seconds=max(90, AUTOMATION_MIN_INTERVAL_SECONDS)):
        return {"ok": True, "skipped": True, "locked": True}
    try:
        return scheduler_tick()
    except Exception as exc:
        try:
            set_setting("automation:last_run_error", str(exc))
        except Exception:
            pass
        return {"ok": False, "error": str(exc)}
    finally:
        release_automation_lock()


@app.before_request
def opportunistic_automation_runner():
    global _BOOT_DONE
    if not _BOOT_DONE:
        try:
            boot_app()
            _BOOT_DONE = True
        except Exception as exc:
            try:
                app.logger.warning("Boot-Initialisierung fehlgeschlagen: %s", exc)
            except Exception:
                pass
    # A page view never triggers mail. A surviving worker may take over the
    # scheduler lock after its previous leader exits.
    if ENABLE_SCHEDULER and not SAFE_MODE and not scheduler.running:
        _ensure_scheduler_started()
    return None


# ---------- Dashboard ----------
def dashboard_stats():
    db = get_db()

    total_customers = saved_customer_count(db=db)
    total_emails = 0
    total_mobile = 0
    try:
        email_sql, mobile_sql, phone_sql, _ = customer_contact_select_sql()
        customer_rows = db.execute(
            f"""
            SELECT _id, {email_sql} AS _mail,
                   {mobile_sql} AS Customer_Mobiltelefon,
                   {phone_sql} AS Customer_PersönlichesTelefon
            FROM _Customers
            WHERE {visible_customer_condition('_Customers')}
            """
        ).fetchall()
        total_customers = len(customer_rows)
        total_emails = sum(1 for row in customer_rows if str(row["_mail"]).strip())
        total_mobile = sum(
            1
            for row in customer_rows
            if str(row["Customer_Mobiltelefon"]).strip() or str(row["Customer_PersönlichesTelefon"]).strip()
        )
    except Exception:
        total_customers = saved_customer_count(db=db)
        if customer_has_column("_mail"):
            total_emails = safe_count(
                f"SELECT COUNT(*) FROM _Customers WHERE {visible_customer_condition('_Customers')} AND _mail IS NOT NULL AND TRIM(_mail) <> ''"
            )
        else:
            total_emails = 0
        mobile_parts = []
        if customer_has_column("Customer_Mobiltelefon"):
            mobile_parts.append("(Customer_Mobiltelefon IS NOT NULL AND TRIM(Customer_Mobiltelefon) <> '')")
        if customer_has_column("Customer_PersönlichesTelefon"):
            mobile_parts.append("(Customer_PersönlichesTelefon IS NOT NULL AND TRIM(Customer_PersönlichesTelefon) <> '')")
        total_mobile = safe_count(
            f"SELECT COUNT(*) FROM _Customers WHERE {visible_customer_condition('_Customers')} AND ({' OR '.join(mobile_parts)})"
        ) if mobile_parts else 0
    upcoming_appointments = safe_count(
        "SELECT COUNT(*) FROM appointments WHERE appointment_at >= ?",
        (datetime.now().isoformat(timespec="minutes"),),
    )
    sent_today = safe_count(
        "SELECT COUNT(*) FROM email_log WHERE date(sent_at) = date('now', 'localtime') AND status = 'sent'"
    )

    birthdays_30 = 0
    if customer_has_column("_birthdate"):
        birthday_rows = db.execute("SELECT _birthdate FROM _Customers WHERE _birthdate IS NOT NULL AND TRIM(_birthdate) <> ''").fetchall()
    else:
        birthday_rows = []

    for row in birthday_rows:
        try:
            birthdate = datetime.fromisoformat(str(row["_birthdate"])).date()
            today = datetime.now().date()
            next_birthday = birthdate.replace(year=today.year)
            if next_birthday < today:
                next_birthday = birthdate.replace(year=today.year + 1)
            if (next_birthday - today).days <= 30:
                birthdays_30 += 1
        except Exception:
            continue

    try:
        inactive_60 = db.execute(
        """
        SELECT COUNT(*)
        FROM _Customers c
        LEFT JOIN (
            SELECT customer_id, MAX(appointment_at) AS last_appointment_at
            FROM appointments
            GROUP BY customer_id
        ) a ON a.customer_id = c._id
        WHERE a.last_appointment_at IS NULL OR a.last_appointment_at < ?
        """,
        ((datetime.now() - timedelta(days=60)).isoformat(timespec="minutes"),),
    ).fetchone()[0]
    except Exception:
        inactive_60 = 0

    today_start = datetime.now().strftime("%Y-%m-%dT00:00")
    tomorrow_start = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%dT00:00")
    week_end = (datetime.now() + timedelta(days=7)).isoformat(timespec="minutes")

    appointments_today = safe_count(
        "SELECT COUNT(*) FROM appointments WHERE appointment_at >= ? AND appointment_at < ?",
        (today_start, tomorrow_start),
    )
    appointments_week = safe_count(
        "SELECT COUNT(*) FROM appointments WHERE appointment_at >= ? AND appointment_at < ?",
        (datetime.now().isoformat(timespec="minutes"), week_end),
    )

    return {
        "total_customers": total_customers,
        "total_emails": total_emails,
        "total_mobile": total_mobile,
        "upcoming_appointments": upcoming_appointments,
        "sent_today": sent_today,
        "birthdays_30": birthdays_30,
        "inactive_60": inactive_60,
        "appointments_today": appointments_today,
        "appointments_week": appointments_week,
    }



def staff_dashboard_counts():
    db = get_db()
    today_start = datetime.now().strftime("%Y-%m-%dT00:00")
    tomorrow_start = (datetime.now() + timedelta(days=1)).strftime("%Y-%m-%dT00:00")
    rows = db.execute(
        """
        SELECT COALESCE(staff_name, ?) AS staff_name, COUNT(*) AS cnt
        FROM appointments
        WHERE appointment_at >= ? AND appointment_at < ?
        GROUP BY COALESCE(staff_name, ?)
        ORDER BY COALESCE(staff_name, ?)
        """,
        (get_default_staff(db), today_start, tomorrow_start, get_default_staff(db), get_default_staff(db)),
    ).fetchall()

    members = get_staff_members(db)
    default_staff = get_default_staff(db)
    data = {name: 0 for name in members}
    for row in rows:
        staff_name = (row["staff_name"] or default_staff).strip() if isinstance(row["staff_name"], str) else default_staff
        if staff_name in data:
            data[staff_name] = int(row["cnt"] or 0)

    return [{"staff_name": name, "count": data.get(name, 0)} for name in members]


def today_appointments(limit=20):
    start_dt = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    end_dt = start_dt + timedelta(days=1)
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    return get_db().execute(
        f"""
        SELECT a.*,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name,
               COALESCE(NULLIF(a.manual_phone, ''), {mobile_sql}) AS Customer_Mobiltelefon,
               COALESCE(NULLIF(a.manual_phone, ''), {phone_sql}) AS Customer_PersoenlichesTelefon
        FROM appointments a
        JOIN _Customers c ON c._id = a.customer_id
        WHERE a.appointment_at >= ? AND a.appointment_at < ?
        ORDER BY a.appointment_at ASC
        LIMIT ?
        """,
        (start_dt.isoformat(timespec="minutes"), end_dt.isoformat(timespec="minutes"), limit),
    ).fetchall()


def due_reminders(limit=20):
    now = datetime.now()
    upcoming_limit = now + timedelta(hours=24)
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    return get_db().execute(
        f"""
        SELECT a.*,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name,
               COALESCE(NULLIF(a.manual_email, ''), c._mail) AS _mail,
               COALESCE(NULLIF(a.manual_phone, ''), {mobile_sql}) AS Customer_Mobiltelefon,
               COALESCE(NULLIF(a.manual_phone, ''), {phone_sql}) AS Customer_PersoenlichesTelefon
        FROM appointments a
        JOIN _Customers c ON c._id = a.customer_id
        WHERE a.appointment_at >= ? AND a.appointment_at <= ?
          AND a.reminder_sent_at IS NULL
        ORDER BY a.appointment_at ASC
        LIMIT ?
        """,
        (now.isoformat(timespec="minutes"), upcoming_limit.isoformat(timespec="minutes"), limit),
    ).fetchall()


def upcoming_birthdays(limit=12):
    rows = get_db().execute(
        """
        SELECT * FROM _Customers
        WHERE _birthdate IS NOT NULL AND TRIM(_birthdate) <> ''
        """
    ).fetchall()

    today = datetime.now().date()
    enriched = []
    for row in rows:
        try:
            birthdate = datetime.fromisoformat(str(row["_birthdate"])).date()
            next_birthday = birthdate.replace(year=today.year)
            if next_birthday < today:
                next_birthday = birthdate.replace(year=today.year + 1)
            enriched.append((next_birthday, row))
        except Exception:
            continue

    enriched.sort(key=lambda item: item[0])
    return [row for _, row in enriched[:limit]]


def inactive_customers(limit=12):
    rows = get_db().execute(
        """
        SELECT c.*, MAX(a.appointment_at) AS last_appointment_at
        FROM _Customers c
        LEFT JOIN appointments a ON a.customer_id = c._id
        WHERE COALESCE(c._name, '') <> '__MANUELLER_TERMIN__'
        GROUP BY c._id
        HAVING last_appointment_at IS NULL OR last_appointment_at < ?
        ORDER BY COALESCE(last_appointment_at, '') ASC, c._name ASC, c._firstname ASC
        LIMIT ?
        """,
        ((datetime.now() - timedelta(days=60)).isoformat(timespec="minutes"), limit),
    ).fetchall()
    return rows


def customer_activity_status(last_appointment_at):
    if not last_appointment_at:
        return "neu"
    try:
        last_dt = datetime.fromisoformat(str(last_appointment_at))
        days = (datetime.now() - last_dt).days
        if days <= 60:
            return "aktiv"
        if days <= 120:
            return "beobachten"
        return "rueckholung"
    except Exception:
        return "neu"


def next_appointments(limit=12):
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    return get_db().execute(
        f"""
        SELECT a.*,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name,
               COALESCE(NULLIF(a.manual_phone, ''), {mobile_sql}) AS Customer_Mobiltelefon,
               COALESCE(NULLIF(a.manual_phone, ''), {phone_sql}) AS Customer_PersoenlichesTelefon
        FROM appointments a
        JOIN _Customers c ON c._id = a.customer_id
        WHERE a.appointment_at >= ?
        ORDER BY a.appointment_at ASC
        LIMIT ?
        """,
        (datetime.now().isoformat(timespec="minutes"), limit),
    ).fetchall()


def appointments_for_day(selected_date, staff_name="Alle", limit=120, db=None):
    conn = db or get_db()
    day_start = datetime.combine(selected_date, datetime.min.time())
    day_end = day_start + timedelta(days=1)
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    query = f"""
        SELECT a.*,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name,
               COALESCE(NULLIF(a.manual_phone, ''), {mobile_sql}) AS Customer_Mobiltelefon,
               COALESCE(NULLIF(a.manual_phone, ''), {phone_sql}) AS Customer_PersoenlichesTelefon,
               COALESCE(NULLIF(a.manual_email, ''), c._mail) AS _mail
        FROM appointments a
        JOIN _Customers c ON c._id = a.customer_id
        WHERE a.appointment_at >= ? AND a.appointment_at < ?
    """
    params = [day_start.isoformat(timespec="minutes"), day_end.isoformat(timespec="minutes")]
    if staff_name and staff_name != "Alle":
        query += " AND COALESCE(a.staff_name, ?) = ?"
        params.extend([get_default_staff(conn), staff_name])
    query += " ORDER BY a.appointment_at ASC LIMIT ?"
    params.append(limit)
    rows = conn.execute(query, tuple(params)).fetchall()
    items = []
    source_staff = staff_name if staff_name in get_staff_options(conn) else "Alle"
    source_mine = 0 if is_admin_world_session() or source_staff == "Alle" else 1
    for row in rows:
        dt = _parse_dt_safe(row["appointment_at"])
        phone_value = customer_phone(row)
        items.append(
            {
                "id": row["id"],
                "customer_id": row["customer_id"],
                "customer_name": customer_full_name(row) or "Manueller Termin",
                "service_label": (row["service_summary"] or row["title"] or "Termin").strip(),
                "staff_name": row["staff_name"] or get_default_staff(conn),
                "staff_label": staff_display_name(row["staff_name"], default=get_default_staff(conn)),
                "status": row["status"] or "geplant",
                "time_label": dt.strftime("%H:%M") if dt else "--:--",
                "appointment_label": dt.strftime("%d.%m.%Y %H:%M") if dt else (row["appointment_at"] or ""),
                "notes_short": ((row["notes"] or "").strip()[:90]),
                "phone": phone_value,
                "call_url": phone_href(phone_value),
                "whatsapp_url": whatsapp_link(row, appointment_whatsapp_text(row, row)),
                "edit_url": (
                    url_for("customer_detail", customer_id=row["customer_id"]) + f"#appointment-{row['id']}"
                    if is_admin_world_session()
                    else url_for(
                        "staff_appointment_edit",
                        appointment_id=row["id"],
                        date=selected_date.isoformat(),
                        staff=source_staff,
                        mine=source_mine,
                    )
                ),
                "detail_url": url_for("customer_detail", customer_id=row["customer_id"]),
            }
        )
    return items


def appointment_duplicate_exists(customer_id, appointment_at, title, staff_name, *, manual_firstname="", manual_lastname="", manual_phone="", db=None):
    conn = db or get_db()
    row = conn.execute(
        """
        SELECT id FROM appointments
        WHERE customer_id = ?
          AND appointment_at = ?
          AND COALESCE(title, '') = ?
          AND COALESCE(staff_name, '') = ?
          AND COALESCE(manual_firstname, '') = ?
          AND COALESCE(manual_lastname, '') = ?
          AND COALESCE(manual_phone, '') = ?
        LIMIT 1
        """,
        (customer_id, appointment_at, title or "", staff_name or "", manual_firstname or "", manual_lastname or "", manual_phone or ""),
    ).fetchone()
    return bool(row)


def appointment_conflict_exists(appointment_id, appointment_at, staff_name, *, customer_id=None, db=None):
    conn = db or get_db()
    params = [appointment_id, appointment_at, staff_name or ""]
    query = """
        SELECT id FROM appointments
        WHERE id <> ?
          AND appointment_at = ?
          AND COALESCE(staff_name, '') = ?
    """
    if customer_id is not None:
        query += " AND customer_id = ?"
        params.append(customer_id)
    query += " LIMIT 1"
    row = conn.execute(query, tuple(params)).fetchone()
    return bool(row)


def calendar_day_redirect_for(date_value, staff_name, *, mine=0):
    safe_staff = staff_name if staff_name in get_staff_options() else "Alle"
    safe_mine = 1 if str(mine).strip().lower() in {"1", "true", "yes", "on"} else 0
    return url_for("calendar_view", view="day", date=date_value, staff=safe_staff, mine=safe_mine)


def appointment_delete_redirect_target(row, fallback_date=None, fallback_staff=None, fallback_mine=0):
    if not row:
        return url_for("staff_today")
    appointment_at = str(row["appointment_at"] or "")
    date_value = appointment_at[:10] if len(appointment_at) >= 10 else (fallback_date or datetime.now().date().isoformat())
    staff_name = (row["staff_name"] or fallback_staff or "Alle").strip()
    if staff_name not in get_staff_options():
        staff_name = fallback_staff or "Alle"
    mine_value = 0 if is_admin_world_session() else (1 if staff_name != "Alle" else fallback_mine)
    return calendar_day_redirect_for(date_value, staff_name or "Alle", mine=mine_value)


def customer_search_results(q="", limit=120, db=None, scope="active"):
    conn = db or get_db()
    q = (q or "").strip()
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    scope = customer_scope_value(scope, allow_all=True)
    query = f"""
        SELECT c.*, MAX(a.appointment_at) AS last_appointment_at,
               COALESCE({mobile_sql}, '') AS mobile_phone,
               COALESCE({phone_sql}, '') AS phone_phone
        FROM _Customers c
        LEFT JOIN appointments a ON a.customer_id = c._id
        WHERE {visible_customer_condition('c')}
          AND {customer_scope_condition('c', scope)}
    """
    params = []
    if q:
        like = f"%{q}%"
        query += f"""
            AND (
                COALESCE(c._name, '') LIKE ?
                OR COALESCE(c._firstname, '') LIKE ?
                OR COALESCE({mobile_sql}, '') LIKE ?
                OR COALESCE({phone_sql}, '') LIKE ?
                OR COALESCE(c._mail, '') LIKE ?
            )
        """
        params.extend([like, like, like, like, like])
    query += """
        GROUP BY c._id
        ORDER BY COALESCE(c._name, '') COLLATE NOCASE ASC, COALESCE(c._firstname, '') COLLATE NOCASE ASC
        LIMIT ?
    """
    params.append(limit)
    return conn.execute(query, tuple(params)).fetchall()


# ---------- PWA ----------
# ---------- PWA ----------
@app.route("/manifest.webmanifest")
@app.route("/manifest.json")
def manifest():
    response = Response("{}\n", status=410, mimetype="application/json")
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return response


@app.route("/service-worker.js")
def service_worker():
    content = """self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    try {
      const keys = await caches.keys();
      await Promise.all(keys.map((key) => caches.delete(key)));
    } catch (_error) {}
    try { await self.registration.unregister(); } catch (_error) {}
  })());
});
"""
    response = Response(content, mimetype="application/javascript")
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    return response


@app.route("/bonuscard/<token>/manifest.webmanifest")
def bonus_card_manifest(token):
    token = (token or "").strip()[:180]
    customer = load_bonus_customer_by_token(get_db(), token)
    if not customer:
        return Response("{}\n", status=404, mimetype="application/manifest+json")
    payload = {
        "id": f"/bonuscard/{token}",
        "name": "Salon Karola Bonuscard",
        "short_name": "Karola Bonus",
        "description": "Pers\u00f6nliche digitale Bonuscard von Salon Karola",
        "start_url": f"/bonuscard/{token}",
        "scope": "/bonuscard/",
        "display": "standalone",
        "background_color": "#0d0b09",
        "theme_color": "#0d0b09",
        "icons": [
            {
                "src": "/static/icons/icon-192.png",
                "sizes": "192x192",
                "type": "image/png",
                "purpose": "any maskable",
            },
            {
                "src": "/static/icons/icon-512.png",
                "sizes": "512x512",
                "type": "image/png",
                "purpose": "any maskable",
            },
        ],
    }
    return apply_no_cache_headers(
        Response(
            json.dumps(payload, ensure_ascii=False),
            mimetype="application/manifest+json",
        )
    )


@app.route("/bonuscard/service-worker.js")
def bonus_card_service_worker():
    content = """self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (event) => event.waitUntil(self.clients.claim()));
self.addEventListener('fetch', (event) => {
  event.respondWith(fetch(event.request, { cache: 'no-store' }));
});
"""
    response = Response(content, mimetype="application/javascript")
    response.headers["Service-Worker-Allowed"] = "/bonuscard/"
    return apply_no_cache_headers(response)


# ---------- Routes ----------
@app.route("/safe-start")
def safe_start():
    diagnose_url = "/login"
    login_url = "/login"
    test_login_url = "/test-login"
    test_staff_url = "/test-staff-today"
    test_admin_url = "/test-admin-dashboard"
    test_sw_url = "/test-service-worker"
    html = f"""<!doctype html>
<html lang="de">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Salon Karola App</title>
  <style>
    body{{font-family:Arial,sans-serif;background:#f5f1ea;color:#1b1b1b;padding:24px;line-height:1.5;}}
    .card{{max-width:560px;margin:4vh auto;background:#fff;border-radius:14px;padding:22px;box-shadow:0 10px 28px rgba(0,0,0,.08);}}
    h1{{margin:0 0 10px;font-size:1.5rem;}}
    p{{margin:0 0 16px;}}
    .row{{display:flex;gap:10px;flex-wrap:wrap;}}
    .btn{{display:inline-block;padding:10px 14px;border-radius:10px;text-decoration:none;border:1px solid #111;color:#111;background:#fff;font-weight:600;}}
  </style>
</head>
<body>
  <section class="card">
    <h1>Salon Karola App</h1>
    <p>App wurde im sicheren Modus gestartet.</p>
    <div class="row">
      <a class="btn" href="{login_url}">Zur Anmeldung</a>
      <a class="btn" href="{test_login_url}">Login testen</a>
      <a class="btn" href="{test_staff_url}">Mitarbeiter Heute testen</a>
      <a class="btn" href="{test_admin_url}">Admin Dashboard testen</a>
      <a class="btn" href="{test_sw_url}">Service Worker Test</a>
      <a class="btn" href="{diagnose_url}">Admin-Diagnose</a>
      <a class="btn" href="#" id="clearCacheBtn">Cache löschen</a>
    </div>
    <p id="safeInfo" style="margin-top:12px;font-size:.92rem;color:#444;"></p>
  </section>
  <script>
    async function disableServiceWorkerForDebug() {{
      var msg = [];
      try {{
        if ("serviceWorker" in navigator) {{
          var regs = await navigator.serviceWorker.getRegistrations();
          msg.push("Service Worker: " + regs.length + " gefunden");
          await Promise.all(regs.map(function (r) {{ return r.unregister().catch(function () {{ return false; }}); }}));
        }}
      }} catch (e) {{
        msg.push("SW-Fehler: " + String(e));
      }}
      try {{
        if ("caches" in window) {{
          var keys = await caches.keys();
          msg.push("Caches: " + keys.length + " gefunden");
          await Promise.all(keys.map(function (k) {{ return caches.delete(k).catch(function () {{ return false; }}); }}));
        }}
      }} catch (e) {{
        msg.push("Cache-Fehler: " + String(e));
      }}
      try {{ localStorage.setItem("sk_sw_disabled_debug", "1"); }} catch (e) {{}}
      var info = document.getElementById("safeInfo");
      if (info) info.textContent = msg.join(" | ") || "Safe-Mode aktiv.";
    }}
    document.getElementById("clearCacheBtn").addEventListener("click", function (event) {{
      event.preventDefault();
      disableServiceWorkerForDebug();
    }});
    disableServiceWorkerForDebug();
  </script>
  <script src="/static/js/safe-start.js?v={APP_VERSION}"></script>
</body>
</html>"""
    return Response(html, mimetype="text/html")


@app.route("/diagnose")
def diagnose():
    if not is_admin_session():
        return redirect(url_for("login"))

    request_host = (request.host or "").strip()
    request_url_root = request.url_root.rstrip("/")
    app_server_url = configured_app_server_url().rstrip("/")
    user_agent = request.headers.get("User-Agent", "")
    secret_status = secret_key_status()
    diagnostics = {
        "app_version": APP_VERSION,
        "server_time": datetime.now().isoformat(timespec="seconds"),
        "secret_key": secret_status,
        "database_path": str(DB_PATH),
        "database_path_absolute": DB_PATH.is_absolute(),
        "database_within_render_disk_mount": bool(detect_render_disk_mount(DB_PATH)),
        "detected_render_disk_mount": str(detect_render_disk_mount(DB_PATH) or ""),
        "database_exists": DB_PATH.exists(),
        "database_size_bytes": (DB_PATH.stat().st_size if DB_PATH.exists() else 0),
        "persistence": persistence_diagnosis(),
        "database_candidates": [],
        "storage_backends": {
            "customers": "SQLite",
            "appointments": "SQLite",
            "mail_templates": "SQLite",
            "app_settings": "SQLite",
            "session_ui_state_client": "localStorage/sessionStorage (nur UI, nicht Kern-Daten)",
        },
        "database_reachable": False,
        "customer_count": "n/a",
        "total_customers": "n/a",
        "active_customers": "n/a",
        "archived_customers": "n/a",
        "deleted_customers": "n/a",
        "deleted_flag_customers": "n/a",
        "empty_name_customers": "n/a",
        "appointment_count": "n/a",
        "latest_customer_name": "",
        "latest_customer_created_at": "",
        "latest_customer_search_hint": "",
        "latest_archived_customers": [],
        "push_configured": False,
        "scheduler_enabled": ENABLE_SCHEDULER,
        "scheduler_running": False,
        "service_worker_enabled": ENABLE_SERVICE_WORKER and not SAFE_MODE,
        "safe_mode": SAFE_MODE,
        "env_flags": {
            "SAFE_MODE": SAFE_MODE,
            "ENABLE_PUSH": ENABLE_PUSH,
            "ENABLE_SCHEDULER": ENABLE_SCHEDULER,
            "ENABLE_SERVICE_WORKER": ENABLE_SERVICE_WORKER,
            "ENABLE_FIREBASE": ENABLE_FIREBASE,
        },
        "host": request_host,
        "request_url_root": request_url_root,
        "request_base_url": request.base_url,
        "render_external_url": (os.getenv("RENDER_EXTERNAL_URL") or "").strip(),
        "android_app_server_url": app_server_url,
        "same_host_as_android_app": bool(app_server_url and request_url_root.rstrip("/") == app_server_url.rstrip("/")),
        "user_agent": user_agent,
        "android_webview_detected": request_looks_like_android_webview(user_agent),
        "manifest_url": "/manifest.json",
        "manifest_reachable": False,
        "manifest_content_type": "",
        "manifest_name": "",
        "manifest_short_name": "",
        "manifest_start_url": "n/a",
        "manifest_icons_count": 0,
        "manifest_icons": [],
        "icon_checks": {},
        "utf8_test": "ä ö ü Ä Ö Ü ß",
        "utf8_phrases": [
            "Persönliches Telefon",
            "Gerät verfügbar",
            "Benachrichtigungen können aktiviert werden",
            "Terminerinnerung",
            "Geburtstagsmail",
        ],
        "pywebpush_available": bool(webpush),
        "vapid_public_available": False,
        "vapid_private_available": False,
        "push_subscription_count": 0,
        "push_last_error": "",
        "push_last_error_at": "",
        "firebase_enabled": ENABLE_FIREBASE,
        "firebase_ready": False,
        "firebase_project_id": "",
        "fcm_token_count": 0,
        "fcm_last_error": "",
        "fcm_last_error_at": "",
        "mail_status": {},
        "mail_last_error": "",
        "mail_last_error_at": "",
        "customer_api_url": f"{request_url_root}{url_for('customer_search_alias')}",
        "customer_count_api_url": f"{request_url_root}{url_for('customer_count_api')}",
        "customer_latest_api_url": f"{request_url_root}{url_for('customer_latest_api')}",
        "customer_debug_list_api_url": f"{request_url_root}{url_for('customer_debug_list_api')}",
        "customer_api_reachable": False,
        "customer_api_cache_control": "no-store, no-cache, must-revalidate, max-age=0",
        "customer_api_cache_control_active": True,
        "customer_audit": {},
        "active_database_target_status": {},
    }
    try:
        db = get_db()
        diagnostics["database_reachable"] = True
        row_customers = db.execute("SELECT COUNT(*) AS cnt FROM _Customers").fetchone()
        row_appointments = db.execute("SELECT COUNT(*) AS cnt FROM appointments").fetchone()
        count_stats = exact_customer_counts(db=db)
        diagnostics["customer_count"] = count_stats["desktop_visible_customers"]
        diagnostics["total_customers"] = count_stats["total_customers"]
        diagnostics["active_customers"] = count_stats["active_customers"]
        diagnostics["archived_customers"] = count_stats["archived_customers"]
        diagnostics["deleted_customers"] = count_stats["deleted_flag_customers"]
        diagnostics["deleted_flag_customers"] = count_stats["deleted_flag_customers"]
        diagnostics["empty_name_customers"] = count_stats["customers_with_empty_name"]
        diagnostics["customer_count_raw"] = int(row_customers["cnt"] or 0) if row_customers else 0
        diagnostics["appointment_count"] = int(row_appointments["cnt"] or 0) if row_appointments else 0
        latest_rows = latest_customer_rows(limit=1, db=db)
        if latest_rows:
            diagnostics["latest_customer_name"] = latest_rows[0]["name"]
            diagnostics["latest_customer_created_at"] = latest_rows[0]["created_at"]
            diagnostics["latest_customer_search_hint"] = latest_rows[0]["name"]
        diagnostics["latest_archived_customers"] = latest_archived_customer_rows(limit=10, db=db)
        diagnostics["customer_audit"] = customer_audit_snapshot(db=db, latest_limit=10, duplicate_limit=25)
        diagnostics["database_candidates"] = database_candidates_snapshot()
        diagnostics["active_database_target_status"] = active_database_target_status(db=db, target_count=402)
        diagnostics["customer_api_reachable"] = True
    except Exception as exc:
        diagnostics["database_reachable"] = False
        diagnostics["database_error"] = str(exc)
        try:
            diagnostics["database_candidates"] = database_candidates_snapshot()
        except Exception:
            diagnostics["database_candidates"] = []
    try:
        diagnostics["scheduler_running"] = bool(getattr(scheduler, "running", False))
    except Exception:
        diagnostics["scheduler_running"] = False
    try:
        diagnostics["push_configured"] = bool(ENABLE_PUSH and push_delivery_ready())
    except Exception:
        diagnostics["push_configured"] = False
    try:
        diagnostics["firebase_ready"] = bool(fcm_ready())
        diagnostics["firebase_project_id"] = firebase_project_id()
    except Exception as exc:
        diagnostics["firebase_error"] = str(exc)
    try:
        diagnostics["mail_status"] = mail_status_summary()
        row_mail_error = db.execute(
            "SELECT error_message, sent_at FROM email_log WHERE COALESCE(status, '') = 'error' AND COALESCE(error_message, '') <> '' ORDER BY sent_at DESC LIMIT 1"
        ).fetchone()
        if row_mail_error:
            diagnostics["mail_last_error"] = row_mail_error["error_message"] or ""
            diagnostics["mail_last_error_at"] = row_mail_error["sent_at"] or ""
    except Exception as exc:
        diagnostics["mail_error"] = str(exc)
    try:
        row_push = db.execute("SELECT COUNT(*) AS cnt FROM push_subscriptions").fetchone()
        diagnostics["push_subscription_count"] = int(row_push["cnt"] or 0) if row_push else 0
        row_fcm = db.execute("SELECT COUNT(*) AS cnt FROM push_subscriptions WHERE provider = 'fcm'").fetchone()
        diagnostics["fcm_token_count"] = int(row_fcm["cnt"] or 0) if row_fcm else 0
        row_push_error = db.execute(
            "SELECT last_error, updated_at FROM push_subscriptions WHERE COALESCE(last_error, '') <> '' ORDER BY COALESCE(updated_at, created_at) DESC LIMIT 1"
        ).fetchone()
        if row_push_error:
            diagnostics["push_last_error"] = row_push_error["last_error"] or ""
            diagnostics["push_last_error_at"] = row_push_error["updated_at"] or ""
        row_fcm_error = db.execute(
            "SELECT last_error, updated_at FROM push_subscriptions WHERE provider = 'fcm' AND COALESCE(last_error, '') <> '' ORDER BY COALESCE(updated_at, created_at) DESC LIMIT 1"
        ).fetchone()
        if row_fcm_error:
            diagnostics["fcm_last_error"] = row_fcm_error["last_error"] or ""
            diagnostics["fcm_last_error_at"] = row_fcm_error["updated_at"] or ""
    except Exception as exc:
        diagnostics["push_error"] = str(exc)
    try:
        manifest_response = manifest()
        diagnostics["manifest_content_type"] = manifest_response.headers.get("Content-Type", "")
        manifest_payload = json.loads(manifest_response.get_data(as_text=True))
        diagnostics["manifest_reachable"] = True
        diagnostics["manifest_name"] = manifest_payload.get("name", "")
        diagnostics["manifest_short_name"] = manifest_payload.get("short_name", "")
        diagnostics["manifest_start_url"] = manifest_payload.get("start_url", "n/a")
        diagnostics["manifest_icons"] = [icon.get("src", "") for icon in manifest_payload.get("icons", []) if isinstance(icon, dict)]
        diagnostics["manifest_icons_count"] = len(diagnostics["manifest_icons"])
    except Exception as exc:
        diagnostics["manifest_reachable"] = False
        diagnostics["manifest_error"] = str(exc)
    try:
        for icon_path in ["/static/icons/icon-192.png", "/static/icons/icon-512.png", "/static/icons/apple-touch-icon.png", "/static/icons/maskable-192.png", "/static/icons/maskable-512.png"]:
            full_path = BASE_DIR / icon_path.lstrip("/")
            exists = full_path.exists()
            diagnostics["icon_checks"][icon_path] = {
                "reachable": exists,
                "http_status": 200 if exists else 404,
                "content_type": "image/png" if exists else "",
                "bytes": (full_path.stat().st_size if exists else 0),
            }
    except Exception as exc:
        diagnostics["icon_error"] = str(exc)
    try:
        diagnostics["vapid_public_available"] = bool(vapid_public_key())
    except Exception:
        diagnostics["vapid_public_available"] = False
    try:
        diagnostics["vapid_private_available"] = bool(vapid_private_key())
    except Exception:
        diagnostics["vapid_private_available"] = False

    payload = json.dumps(diagnostics, ensure_ascii=False, indent=2)
    html = f"""<!doctype html>
<html lang="de">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Diagnose - Salon Karola App</title>
  <style>
    body{{font-family:Arial,sans-serif;background:#111;color:#f6f6f6;padding:18px;}}
    .card{{max-width:860px;margin:0 auto;background:#1e1e1e;border-radius:12px;padding:16px;}}
    pre{{white-space:pre-wrap;word-break:break-word;font-size:12px;line-height:1.5;}}
    .row{{display:flex;gap:10px;flex-wrap:wrap;margin-bottom:12px;}}
    .btn{{display:inline-block;padding:8px 12px;border-radius:8px;text-decoration:none;border:1px solid #aaa;color:#fff;}}
  </style>
</head>
<body>
  <section class="card">
    <div class="row">
      <a class="btn" href="/safe-start">Sicherer Start</a>
      <a class="btn" href="/login">Zur Anmeldung</a>
      <a class="btn" href="/admin/icon-check">Icon-Check</a>
      <a class="btn" href="/admin/customer-audit">Kontakt-Audit</a>
      <a class="btn" href="/export/customers.csv">CSV-Export</a>
      <a class="btn" href="#" onclick="location.reload();return false;">Erneut laden</a>
      <a class="btn" href="#" id="diagResetCache">App-Cache zurücksetzen</a>
      <a class="btn" href="/admin/customers?q={quote((diagnostics.get("latest_customer_search_hint") or "").strip())}">Kunden-Sync testen</a>
    </div>
    <div class="row" style="margin-top:6px;">
      <div style="display:grid;gap:4px;min-width:130px;">
        <strong>Icon 192</strong>
        <img src="/static/icons/icon-192.png?v={APP_VERSION}" alt="Icon 192" style="width:64px;height:64px;border-radius:12px;border:1px solid #666;background:#0f172a;" />
      </div>
      <div style="display:grid;gap:4px;min-width:130px;">
        <strong>Icon 512</strong>
        <img src="/static/icons/icon-512.png?v={APP_VERSION}" alt="Icon 512" style="width:64px;height:64px;border-radius:12px;border:1px solid #666;background:#0f172a;" />
      </div>
      <div style="display:grid;gap:4px;min-width:130px;">
        <strong>Apple Touch</strong>
        <img src="/static/icons/apple-touch-icon.png?v={APP_VERSION}" alt="Apple Touch Icon" style="width:64px;height:64px;border-radius:12px;border:1px solid #666;background:#0f172a;" />
      </div>
      <div style="display:grid;gap:4px;min-width:130px;">
        <strong>Maskable 192</strong>
        <img src="/static/icons/maskable-192.png?v={APP_VERSION}" alt="Maskable 192" style="width:64px;height:64px;border-radius:12px;border:1px solid #666;background:#0f172a;" />
      </div>
      <div style="display:grid;gap:4px;min-width:130px;">
        <strong>Maskable 512</strong>
        <img src="/static/icons/maskable-512.png?v={APP_VERSION}" alt="Maskable 512" style="width:64px;height:64px;border-radius:12px;border:1px solid #666;background:#0f172a;" />
      </div>
    </div>
    <pre id="diagServer">{payload}</pre>
    <pre id="diagClient"></pre>
  </section>
  <script src="/static/js/safe-fetch.js?v={APP_VERSION}"></script>
  <script>
    (function () {{
      var lines = [];
      try {{
        lines.push("localStorage verfügbar: ja");
        lines.push("JS-Fehler: " + (localStorage.getItem("sk_last_runtime_errors") || "[]"));
        lines.push("API-Fehler: " + (localStorage.getItem("sk_last_api_errors") || "[]"));
      }} catch (e) {{
        lines.push("localStorage verfügbar: nein");
        lines.push("localStorage Fehler: " + String(e));
      }}
      try {{
        lines.push("Notification verfügbar: " + (("Notification" in window) ? "ja" : "nein"));
        lines.push("PushManager verfügbar: " + (("PushManager" in window) ? "ja" : "nein"));
        lines.push("ServiceWorker verfügbar: " + (("serviceWorker" in navigator) ? "ja" : "nein"));
        lines.push("Notification.permission: " + (("Notification" in window) ? Notification.permission : "n/a"));
        lines.push("Viewport: " + window.innerWidth + "x" + window.innerHeight);
        lines.push("Mobile erkannt: " + (window.innerWidth <= 768 ? "ja" : "nein"));
        lines.push("Desktop erkannt: " + (window.innerWidth > 1024 ? "ja" : "nein"));
        lines.push("Android WebView erkannt: " + (((navigator.userAgent || "").includes("wv") || !!window.Capacitor) ? "ja" : "nein"));
        lines.push("AndroidPush Bridge vorhanden: " + (window.AndroidPush ? "ja" : "nein"));
        lines.push("Web Push verfügbar: " + ((("PushManager" in window) && ("serviceWorker" in navigator)) ? "ja" : "nein"));
        lines.push("Admin Shell aktiv: " + (document.body.classList.contains("admin-mode") ? "ja" : "nein"));
        lines.push("Staff Shell aktiv: " + (document.body.classList.contains("employee-mode") ? "ja" : "nein"));
        lines.push("Bottom Nav vorhanden: " + (document.querySelector(".mobile-app-dock") ? "ja" : "nein"));
        lines.push("Mobile Drawer vorhanden: " + (document.getElementById("mainNavLinks") ? "ja" : "nein"));
        lines.push("Cache Storage verfügbar: " + (("caches" in window) ? "ja" : "nein"));
        lines.push("Aktuelle URL: " + window.location.href);
      }} catch (e) {{
        lines.push("Client Push-Check Fehler: " + String(e));
      }}
      try {{
        if (typeof window.safeFetch === "function") {{
          window.safeFetch("/api/customers/count?_ts=" + Date.now(), {{ credentials: "same-origin", cache: "no-store", timeoutMs: 12000 }}).then(function (result) {{
            lines.push("API /api/customers/count erreichbar: " + (result.ok ? "ja" : "nein"));
            lines.push("API count payload: " + (result.ok && result.data ? JSON.stringify(result.data) : (result.error || "unbekannt")));
            document.getElementById("diagClient").textContent = lines.join("\\n");
          }});
          window.safeFetch("/api/customers/latest?_ts=" + Date.now(), {{ credentials: "same-origin", cache: "no-store", timeoutMs: 12000 }}).then(function (result) {{
            lines.push("API /api/customers/latest erreichbar: " + (result.ok ? "ja" : "nein"));
            if (result.ok && result.data && Array.isArray(result.data.items) && result.data.items.length) {{
              lines.push("Neuester Kunde laut API: " + ((result.data.items[0].name || "?") + " | " + (result.data.items[0].created_at || "ohne created_at")));
            }}
            document.getElementById("diagClient").textContent = lines.join("\\n");
          }});
        }} else {{
          lines.push("safeFetch verfügbar: nein");
        }}
      }} catch (e) {{
        lines.push("Kunden-API Diagnosefehler: " + String(e));
      }}
      try {{
        if ("serviceWorker" in navigator) {{
          navigator.serviceWorker.getRegistration().then(function(reg) {{
            lines.push("ServiceWorker registriert: " + (reg ? "ja" : "nein"));
            if (reg && reg.pushManager) {{
              reg.pushManager.getSubscription().then(function(sub) {{
                lines.push("Push-Subscription vorhanden: " + (sub ? "ja" : "nein"));
                document.getElementById("diagClient").textContent = lines.join("\\n");
              }}).catch(function(err) {{
                lines.push("Push-Subscription Fehler: " + String(err));
                document.getElementById("diagClient").textContent = lines.join("\\n");
              }});
            }} else {{
              document.getElementById("diagClient").textContent = lines.join("\\n");
            }}
          }}).catch(function(err) {{
            lines.push("ServiceWorker-Registrierung Fehler: " + String(err));
            document.getElementById("diagClient").textContent = lines.join("\\n");
          }});
        }}
      }} catch (e) {{
        lines.push("ServiceWorker Diagnosefehler: " + String(e));
      }}
      try {{
        window.resetAppCache = async function resetAppCache() {{
          if ("serviceWorker" in navigator) {{
            var regs = await navigator.serviceWorker.getRegistrations();
            await Promise.all(regs.map(function (reg) {{ return reg.unregister().catch(function () {{ return false; }}); }}));
          }}
          if ("caches" in window) {{
            var keys = await caches.keys();
            await Promise.all(keys.map(function (key) {{ return caches.delete(key).catch(function () {{ return false; }}); }}));
          }}
          try {{
            ["updateAvailable","forceUpdate","needsUpdate","appVersion","lastVersion","swUpdate","cacheVersion","hasUpdate","sk_seen_app_version","sk_update_prompt_deferred"].forEach(function (key) {{
              try {{ localStorage.removeItem(key); }} catch (e) {{}}
              try {{ sessionStorage.removeItem(key); }} catch (e) {{}}
            }});
          }} catch (e) {{}}
          window.location.reload();
        }};
      }} catch (e) {{}}

      try {{
        var resetBtn = document.getElementById("diagResetCache");
        if (resetBtn) {{
          resetBtn.addEventListener("click", function (event) {{
            event.preventDefault();
            (async function () {{
              try {{
                if (typeof window.resetAppCache === "function") {{
                  await window.resetAppCache();
                  return;
                }}
              }} catch (err) {{
                alert("Cache-Reset fehlgeschlagen: " + String(err));
              }}
            }})();
          }});
        }}
      }} catch (e) {{}}
      try {{
        document.getElementById("diagClient").textContent = lines.join("\\n");
      }} catch (e) {{}}
    }})();
  </script>
</body>
</html>"""
    return Response(html, mimetype="text/html")


@app.route("/admin/database-check")
@admin_required
def admin_database_check():
    db = get_db()
    count_stats = exact_customer_counts(db=db)
    payload = {
        "ok": True,
        "database_path": str(DB_PATH),
        "total_customers": count_stats["total_customers"],
        "active_customers": count_stats["active_customers"],
        "archived_customers": count_stats["archived_customers"],
        "deleted_customers": count_stats["deleted_flag_customers"],
        "latest_customers": latest_customer_rows(limit=10, db=db, scope="all"),
        "latest_archived_customers": latest_archived_customer_rows(limit=10, db=db),
        "customer_audit": customer_audit_snapshot(db=db, latest_limit=10, duplicate_limit=25),
        "app_version": APP_VERSION,
    }
    return json_no_store(payload)


@app.route("/admin/icon-check")
@admin_required
def admin_icon_check():
    icon_paths = [
        "/static/icons/icon-192.png",
        "/static/icons/icon-512.png",
        "/static/icons/apple-touch-icon.png",
        "/static/icons/maskable-192.png",
        "/static/icons/maskable-512.png",
    ]
    cards = []
    for icon_path in icon_paths:
        full_path = BASE_DIR / icon_path.lstrip("/")
        exists = full_path.exists()
        cards.append(
            {
                "path": icon_path,
                "exists": exists,
                "status": 200 if exists else 404,
                "content_type": "image/png" if exists else "",
                "bytes": full_path.stat().st_size if exists else 0,
            }
        )

    cards_html = []
    for row in cards:
        cards_html.append(
            f"""
            <article class="card">
              <h3>{row["path"]}</h3>
              <img src="{row["path"]}?v={APP_VERSION}" alt="{row["path"]}" style="width:96px;height:96px;border-radius:16px;border:1px solid #ddd;background:#0f172a;" />
              <p>Status: {"OK" if row["exists"] else "Fehler"} | HTTP: {row["status"]} | Typ: {row["content_type"] or "-"} | Größe: {row["bytes"]} Bytes</p>
            </article>
            """
        )

    page = f"""<!doctype html>
<html lang="de">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Icon Check - Salon Karola</title>
  <style>
    body{{font-family:Arial,sans-serif;background:#f7f3ee;color:#1f1f1f;padding:16px;}}
    .wrap{{max-width:980px;margin:0 auto;}}
    .row{{display:flex;gap:12px;flex-wrap:wrap;}}
    .card{{background:#fff;border-radius:12px;padding:12px;min-width:250px;flex:1 1 250px;border:1px solid #e8dece;}}
    .btn{{display:inline-block;padding:10px 12px;border:1px solid #222;border-radius:8px;text-decoration:none;color:#111;background:#fff;font-weight:600;}}
  </style>
</head>
<body>
  <section class="wrap">
    <p><a class="btn" href="/admin">Zurück zum Admin</a> <a class="btn" href="/diagnose">Zur Diagnose</a></p>
    <h1>Icon Check</h1>
    <p>Manifest: <a href="/manifest.json?v={APP_VERSION}" target="_blank" rel="noopener">/manifest.json</a></p>
    <div class="row">{''.join(cards_html)}</div>
  </section>
</body>
</html>"""
    return Response(page, mimetype="text/html")


@app.route("/test-login")
def test_login():
    login_options = default_login_options()
    options_html = "\n".join(
        [f'<option value="{option["staff_name"]}">{option["label"]}</option>' for option in login_options]
    )
    html = f"""<!doctype html>
<html lang="de"><head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Test Login - Salon Karola App</title>
  <style>body{{font-family:Arial,sans-serif;background:#f4efe8;color:#1f1f1f;padding:20px}}.card{{max-width:620px;margin:0 auto;background:#fff;padding:18px;border-radius:12px}}label{{display:block;margin-top:10px}}input,select{{width:100%;padding:10px}}button,a{{display:inline-block;margin-top:12px;padding:10px 14px;border:1px solid #222;border-radius:8px;background:#fff;color:#111;text-decoration:none;font-weight:600}}</style>
</head><body>
  <section class="card">
    <h1>Test Login</h1>
    <p>Status: OK | Route: /test-login | Push: inaktiv | Service Worker: inaktiv | Firebase: inaktiv | Scheduler: {"aktiv" if ENABLE_SCHEDULER and not SAFE_MODE else "inaktiv"}</p>
    <form method="post" action="/login">
      <input type="hidden" name="action" value="login">
      <label for="staff_name">Name</label>
      <select id="staff_name" name="staff_name" required>{options_html}</select>
      <label for="password">Passwort</label>
      <input id="password" type="password" name="password" autocomplete="current-password" required>
      <button type="submit">Einloggen</button>
    </form>
    <a href="/safe-start">Zurück zu Safe-Start</a>
  </section>
  <script src="/static/js/login.js?v={APP_VERSION}"></script>
</body></html>"""
    return Response(html, mimetype="text/html")


@app.route("/test-staff-today")
@login_required
def test_staff_today():
    try:
        db = get_db()
        staff_name = _normalize_staff_name(session.get("staff_name"), default=default_staff_for_simple_mode(db), db=db)
        selected_date = datetime.now().date()
        items = appointments_for_day(selected_date, staff_name, limit=40, db=db)
        rows = []
        for item in items[:40]:
            call_url = item.get("call_url") or ""
            wa_url = item.get("whatsapp_url") or ""
            row = f"<li><strong>{item.get('time_label','')}</strong> - {item.get('customer_name','')} ({item.get('staff_name','')})"
            if call_url:
                row += f' | <a href="{call_url}">Telefon</a>'
            if wa_url:
                row += f' | <a href="{wa_url}" target="_blank" rel="noopener">WhatsApp</a>'
            row += "</li>"
            rows.append(row)
        list_html = "<ul>" + "\n".join(rows) + "</ul>" if rows else "<p>Heute keine Termine.</p>"
        status = "OK"
        error_text = ""
    except Exception as exc:
        list_html = ""
        status = "Fehler"
        error_text = str(exc)
    html = f"""<!doctype html><html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Test Mitarbeiter Heute</title>
<style>body{{font-family:Arial,sans-serif;background:#f4efe8;color:#1f1f1f;padding:20px}}.card{{max-width:760px;margin:0 auto;background:#fff;padding:18px;border-radius:12px}}a{{color:#111}} .err{{color:#9a1f1f;font-weight:700}}</style></head><body>
<section class="card"><h1>Test Mitarbeiter Heute</h1>
<p>Status: {status} | Route: /test-staff-today | Push: inaktiv | Service Worker: inaktiv | Firebase: inaktiv | Scheduler: {"aktiv" if ENABLE_SCHEDULER and not SAFE_MODE else "inaktiv"}</p>
{f'<p class="err">Fehler: {error_text}</p>' if error_text else list_html}
<a href="/safe-start">Zurück zu Safe-Start</a></section></body></html>"""
    return Response(html, mimetype="text/html")


@app.route("/test-admin-dashboard")
@admin_required
def test_admin_dashboard():
    status = "OK"
    error_text = ""
    customers = today_count = next_7_days = 0
    try:
        db = get_db()
        customers = saved_customer_count(db=db)
        day_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = day_start + timedelta(days=1)
        week_end = day_start + timedelta(days=7)
        row_today = db.execute("SELECT COUNT(*) AS cnt FROM appointments WHERE appointment_at >= ? AND appointment_at < ?", (day_start.isoformat(timespec="minutes"), day_end.isoformat(timespec="minutes"))).fetchone()
        row_week = db.execute("SELECT COUNT(*) AS cnt FROM appointments WHERE appointment_at >= ? AND appointment_at < ?", (day_start.isoformat(timespec="minutes"), week_end.isoformat(timespec="minutes"))).fetchone()
        today_count = int(row_today["cnt"] or 0) if row_today else 0
        next_7_days = int(row_week["cnt"] or 0) if row_week else 0
    except Exception as exc:
        status = "Fehler"
        error_text = str(exc)
    html = f"""<!doctype html><html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Test Admin Dashboard</title>
<style>body{{font-family:Arial,sans-serif;background:#f4efe8;color:#1f1f1f;padding:20px}}.card{{max-width:760px;margin:0 auto;background:#fff;padding:18px;border-radius:12px}}.grid{{display:grid;grid-template-columns:repeat(3,minmax(120px,1fr));gap:10px}}.box{{border:1px solid #ddd;border-radius:8px;padding:12px}}a{{display:inline-block;margin-top:12px;color:#111}}</style></head><body>
<section class="card"><h1>Test Admin Dashboard</h1>
<p>Status: {status} | Route: /test-admin-dashboard | Push: inaktiv | Service Worker: inaktiv | Firebase: inaktiv | Scheduler: {"aktiv" if ENABLE_SCHEDULER and not SAFE_MODE else "inaktiv"}</p>
{f'<p style="color:#9a1f1f;font-weight:700">Fehler: {error_text}</p>' if error_text else f'<div class="grid"><div class="box"><strong>Kunden</strong><div>{customers}</div></div><div class="box"><strong>Termine heute</strong><div>{today_count}</div></div><div class="box"><strong>Naechste 7 Tage</strong><div>{next_7_days}</div></div></div>'}
<a href="/safe-start">Zurück zu Safe-Start</a></section></body></html>"""
    return Response(html, mimetype="text/html")


@app.route("/test-service-worker")
@login_required
def test_service_worker():
    html = f"""<!doctype html><html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Test Service Worker</title>
<style>body{{font-family:Arial,sans-serif;background:#f4efe8;color:#1f1f1f;padding:20px}}.card{{max-width:760px;margin:0 auto;background:#fff;padding:18px;border-radius:12px}}button,a{{display:inline-block;margin:8px 8px 0 0;padding:10px 14px;border:1px solid #222;border-radius:8px;background:#fff;color:#111;text-decoration:none;font-weight:600}}pre{{background:#111;color:#f5f5f5;padding:12px;border-radius:8px;white-space:pre-wrap}}</style></head><body>
<section class="card"><h1>Service Worker Test</h1>
<p>Status: dauerhaft deaktiviert | Route: /test-service-worker | Push: inaktiv | Service Worker: deaktiviert | Firebase: inaktiv | Scheduler: {"aktiv" if ENABLE_SCHEDULER and not SAFE_MODE else "inaktiv"}</p>
<button id="unregisterBtn">Service Worker und Cache bereinigen</button>
<a href="/safe-start">Zurück zu Safe-Start</a>
<pre id="out">Warte auf Test...</pre></section>
<script src="/static/js/pwa-cleanup.js?v={APP_VERSION}"></script>
<script src="/static/js/service-worker-register.js?v={APP_VERSION}"></script>
</body></html>"""
    return Response(html, mimetype="text/html")


@app.route("/test-push")
@admin_required
def test_push():
    return redirect(url_for("safe_start"))


@app.route("/login", methods=["GET", "POST"])
def login():
    login_options = default_login_options()
    db = get_db()
    next_target = safe_next_target(request.args.get("next"), fallback_endpoint="index")
    if request.method == "POST":
        action = (request.form.get("action") or "login").strip().lower()
        selected_staff = _normalize_staff_name(request.form.get("staff_name"), default=get_default_staff(db), db=db)
        user = fetch_user_for_staff(db, selected_staff)
        remember_device = (request.form.get("remember_device") or "").strip().lower() in {"1", "true", "on", "yes"}

        if action == "setup":
            password = request.form.get("new_password", "")
            password_confirm = request.form.get("new_password_confirm", "")
            if not user:
                flash("Benutzer konnte nicht vorbereitet werden.")
            elif len(password) < 4:
                flash("Bitte ein Passwort mit mindestens 4 Zeichen wählen.")
            elif password != password_confirm:
                flash("Die beiden Passwörter stimmen nicht überein.")
            else:
                db.execute(
                    "UPDATE staff_users SET password = ? WHERE id = ?",
                    (hash_password(password), user["id"]),
                )
                db.commit()
                login_user(user, staff_name=selected_staff, remember_device=remember_device)
                flash(f"Passwort für {selected_staff} gespeichert. Willkommen, {selected_staff}.")
                return redirect(next_target if next_target != url_for("index") else default_route_after_login(selected_staff))
        else:
            password = request.form.get("password", "")
            if not user:
                flash("Benutzer nicht gefunden.")
            elif not user_has_password(user):
                flash(f"Fuer {selected_staff} wurde noch kein Passwort angelegt. Bitte zuerst registrieren.")
            elif verify_password(user["password"], password):
                if not password_is_hashed(user["password"]):
                    db.execute(
                        "UPDATE staff_users SET password = ? WHERE id = ?",
                        (hash_password(password), user["id"]),
                    )
                    db.commit()
                staff_name = resolve_staff_name_for_user(user, db=db)
                login_user(user, staff_name=staff_name, remember_device=remember_device)
                flash(f"Login erfolgreich: {staff_name}.")
                return redirect(next_target if next_target != url_for("index") else default_route_after_login(staff_name))
            else:
                flash("Login fehlgeschlagen.")

    setup_states = {}
    for option in login_options:
        user = fetch_user_for_staff(db, option["staff_name"])
        setup_states[option["staff_name"]] = {"has_password": user_has_password(user)}
    return render_template(
        "login.html",
        login_options=login_options,
        setup_states=setup_states,
        passkeys_ready=passkeys_ready(),
        current_endpoint="login",
    )


@app.route("/api/passkeys/register/options", methods=["POST"])
@login_required
def passkey_register_options():
    if not passkeys_ready():
        return {"ok": False, "error": "Passkeys sind serverseitig noch nicht aktiv."}, 503
    db = get_db()
    user = db.execute("SELECT * FROM staff_users WHERE username = ? LIMIT 1", (session.get("username"),)).fetchone()
    if not user:
        return {"ok": False, "error": "Benutzer nicht gefunden."}, 404
    existing = passkey_credentials_for_user(db, user["id"])
    options = generate_registration_options(
        rp_id=current_passkey_rp_id(),
        rp_name=current_passkey_rp_name(),
        user_id=str(user["id"]).encode("utf-8"),
        user_name=user["username"],
        user_display_name=user["display_name"] or user["username"],
        exclude_credentials=[PublicKeyCredentialDescriptor(id=_b64url_decode(row["credential_id"])) for row in existing],
        authenticator_selection=AuthenticatorSelectionCriteria(
            resident_key=ResidentKeyRequirement.PREFERRED,
            user_verification=UserVerificationRequirement.PREFERRED,
        ),
    )
    session["passkey_register_challenge"] = _b64url_encode(options.challenge)
    return Response(options_to_json(options), mimetype="application/json")


@app.route("/api/passkeys/register/verify", methods=["POST"])
@login_required
def passkey_register_verify():
    if not passkeys_ready():
        return {"ok": False, "error": "Passkeys sind serverseitig noch nicht aktiv."}, 503
    challenge = session.get("passkey_register_challenge")
    if not challenge:
        return {"ok": False, "error": "Passkey-Registrierung muss neu gestartet werden."}, 400
    payload = request.get_json(silent=True) or {}
    db = get_db()
    user = db.execute("SELECT * FROM staff_users WHERE username = ? LIMIT 1", (session.get("username"),)).fetchone()
    if not user:
        return {"ok": False, "error": "Benutzer nicht gefunden."}, 404
    try:
        if hasattr(RegistrationCredential, "parse_obj"):
            credential = RegistrationCredential.parse_obj(payload)
        else:
            credential = RegistrationCredential.parse_raw(json.dumps(payload))
        verification = verify_registration_response(
            credential=credential,
            expected_challenge=_b64url_decode(challenge),
            expected_rp_id=current_passkey_rp_id(),
            expected_origin=current_passkey_origin(),
            require_user_verification=True,
        )
    except Exception as exc:
        return {"ok": False, "error": f"Passkey konnte nicht gespeichert werden: {exc}"}, 400
    transports = payload.get("response", {}).get("transports") or []
    db.execute(
        """
        INSERT INTO webauthn_credentials(user_id, credential_id, public_key, sign_count, transports, created_at, last_used_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(credential_id) DO UPDATE SET
            user_id = excluded.user_id,
            public_key = excluded.public_key,
            sign_count = excluded.sign_count,
            transports = excluded.transports,
            last_used_at = excluded.last_used_at
        """,
        (
            user["id"],
            _b64url_encode(verification.credential_id),
            _b64url_encode(verification.credential_public_key),
            int(verification.sign_count or 0),
            json.dumps(transports),
            datetime.now().isoformat(timespec="seconds"),
            datetime.now().isoformat(timespec="seconds"),
        ),
    )
    db.commit()
    session.pop("passkey_register_challenge", None)
    return {"ok": True, "message": "Fingerabdruck/Passkey wurde für dieses Gerät gespeichert."}


@app.route("/api/passkeys/auth/options", methods=["POST"])
def passkey_auth_options():
    if not passkeys_ready():
        return {"ok": False, "error": "Passkeys sind serverseitig noch nicht aktiv."}, 503
    payload = request.get_json(silent=True) or {}
    selected_staff = _normalize_staff_name(payload.get("staff_name"), default=DEFAULT_STAFF)
    db = get_db()
    user = fetch_user_for_staff(db, selected_staff)
    if not user:
        return {"ok": False, "error": "Benutzer nicht gefunden."}, 404
    credentials = passkey_credentials_for_user(db, user["id"])
    if not credentials:
        return {"ok": False, "error": f"Für {selected_staff} ist auf diesem Konto noch kein Fingerabdruck/Passkey eingerichtet."}, 400
    options = generate_authentication_options(
        rp_id=current_passkey_rp_id(),
        allow_credentials=[PublicKeyCredentialDescriptor(id=_b64url_decode(row["credential_id"])) for row in credentials],
        user_verification=UserVerificationRequirement.PREFERRED,
    )
    session["passkey_auth_challenge"] = _b64url_encode(options.challenge)
    session["passkey_auth_staff"] = selected_staff
    session["passkey_auth_remember"] = bool(payload.get("remember_device"))
    return Response(options_to_json(options), mimetype="application/json")


@app.route("/api/passkeys/auth/verify", methods=["POST"])
def passkey_auth_verify():
    if not passkeys_ready():
        return {"ok": False, "error": "Passkeys sind serverseitig noch nicht aktiv."}, 503
    payload = request.get_json(silent=True) or {}
    challenge = session.get("passkey_auth_challenge")
    selected_staff = _normalize_staff_name(session.get("passkey_auth_staff"), default=DEFAULT_STAFF)
    if not challenge:
        return {"ok": False, "error": "Passkey-Anmeldung muss neu gestartet werden."}, 400
    credential_id = (((payload.get("id") or "").strip()) or ((payload.get("rawId") or "").strip()))
    if not credential_id:
        return {"ok": False, "error": "Passkey-ID fehlt."}, 400
    db = get_db()
    row = find_passkey_by_credential_id(db, credential_id)
    if not row:
        return {"ok": False, "error": "Passkey nicht gefunden."}, 404
    if resolve_staff_name_for_user(row) != selected_staff:
        return {"ok": False, "error": "Passkey gehört nicht zum gewählten Namen."}, 400
    try:
        if hasattr(AuthenticationCredential, "parse_obj"):
            credential = AuthenticationCredential.parse_obj(payload)
        else:
            credential = AuthenticationCredential.parse_raw(json.dumps(payload))
        verification = verify_authentication_response(
            credential=credential,
            expected_challenge=_b64url_decode(challenge),
            expected_rp_id=current_passkey_rp_id(),
            expected_origin=current_passkey_origin(),
            credential_public_key=_b64url_decode(row["public_key"]),
            credential_current_sign_count=int(row["sign_count"] or 0),
            require_user_verification=True,
        )
    except Exception as exc:
        return {"ok": False, "error": f"Passkey-Anmeldung fehlgeschlagen: {exc}"}, 400
    db.execute(
        "UPDATE webauthn_credentials SET sign_count = ?, last_used_at = ? WHERE id = ?",
        (int(verification.new_sign_count or 0), datetime.now().isoformat(timespec="seconds"), row["id"]),
    )
    db.commit()
    login_user(row, staff_name=selected_staff, remember_device=bool(session.get("passkey_auth_remember")))
    session.pop("passkey_auth_challenge", None)
    session.pop("passkey_auth_staff", None)
    session.pop("passkey_auth_remember", None)
    return {"ok": True, "redirect_url": url_for("calendar_view")}


@app.route("/api/passkeys/status")
def passkey_status():
    enabled = passkeys_ready()
    configured = bool((request.is_secure or current_passkey_origin().startswith("https://")) and current_passkey_rp_id())
    return {"ok": True, "enabled": enabled and configured, "backend_ready": enabled, "logged_in": bool(session.get("admin_logged_in")), "staff_name": session.get("staff_name") or DEFAULT_STAFF}


@app.route("/logout")
def logout():
    session.clear()
    flash("Du wurdest abgemeldet.")
    return redirect(url_for("login"))


@app.route("/")
@login_required
def index():
    if SAFE_MODE:
        return redirect(url_for("safe_start"))
    if is_admin_session():
        return redirect(url_for("admin_home"))
    return redirect(url_for("staff_today"))


@app.route("/dashboard")
@login_required
def dashboard():
    # Legacy shortcut: canonical admin landing path is /admin/dashboard.
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/start")
@admin_required
def admin_start():
    # Legacy admin entrypoint: keep it as a simple alias to the main dashboard.
    return redirect(url_for("admin_dashboard"))


@app.route("/app/staff")
@login_required
def switch_to_staff_app():
    set_ui_world("staff")
    return redirect(url_for("staff_today"))


@app.route("/app/admin")
@admin_required
def switch_to_admin_app():
    set_ui_world("admin")
    return redirect(url_for("admin_dashboard"))


@app.route("/staff/today")
@login_required
def staff_today():
    set_ui_world("staff")
    db = get_db()
    selected_date = parse_iso_date(request.args.get("date"))
    own_staff = default_staff_for_simple_mode(db)
    mine_mode = (request.args.get("mine") or "").strip().lower() in {"1", "true", "yes", "on"}
    staff_raw = (request.args.get("staff") or ("Alle" if not mine_mode else own_staff)).strip()
    if mine_mode or not staff_raw or staff_raw == "Sven":
        staff_raw = own_staff
    if staff_raw not in get_staff_options(db):
        staff_raw = own_staff

    all_items = appointments_for_day(selected_date, "Alle", limit=180, db=db)
    own_items = appointments_for_day(selected_date, own_staff, limit=120, db=db)
    filtered_items = own_items if mine_mode else appointments_for_day(selected_date, staff_raw, limit=180, db=db)

    active_columns = {member: [] for member in staff_members_for_simple_mode(db)}
    col_legacy = []
    col_general = []
    for item in all_items:
        staff_name = (item.get("staff_name") or "").strip()
        if staff_name in active_columns:
            active_columns[staff_name].append(item)
        elif staff_name in RETIRED_STAFF_NAMES:
            col_legacy.append(item)
        else:
            col_general.append(item)

    visible_sections = []
    if mine_mode:
        visible_sections.append(
            {
                "title": own_staff,
                "subtitle": "Meine Termine",
                "items": filtered_items,
                "free_slots": quick_free_slots_for_staff(selected_date, own_staff),
            }
        )
    elif staff_raw in active_columns:
        visible_sections.append(
            {
                "title": staff_raw,
                "subtitle": f"Heute fuer {staff_raw}",
                "items": active_columns[staff_raw],
                "free_slots": quick_free_slots_for_staff(selected_date, staff_raw),
            }
        )
    else:
        for member, items in active_columns.items():
            visible_sections.append(
                {
                    "title": member,
                    "subtitle": f"Schneller Start fuer {member}",
                    "items": items,
                    "free_slots": quick_free_slots_for_staff(selected_date, member),
                }
            )
        if col_legacy:
            visible_sections.append(
                {
                    "title": "Bestehende Termine",
                    "subtitle": "Bitte bei Bedarf neu zuordnen",
                    "items": col_legacy,
                    "free_slots": [],
                }
            )
        if col_general:
            visible_sections.append(
                {
                    "title": "Ohne Zuordnung",
                    "subtitle": "Bitte manuell pruefen",
                    "items": col_general,
                    "free_slots": [],
                }
            )

    next_item = None
    now_dt = datetime.now()
    for item in filtered_items:
        item_dt = _parse_dt_safe(f"{selected_date.isoformat()}T{item.get('time_label', '')}")
        if selected_date > now_dt.date() or (item_dt and item_dt >= now_dt):
            next_item = item
            break
    if not next_item and filtered_items:
        next_item = filtered_items[0]

    chip_dates = []
    today = datetime.now().date()
    for offset in range(-1, 4):
        chip_date = selected_date + timedelta(days=offset)
        if chip_date == today:
            label = "Heute"
        elif chip_date == today + timedelta(days=1):
            label = "Morgen"
        else:
            label = format_day_chip_label_de(chip_date)
        chip_dates.append({"date": chip_date.isoformat(), "label": label})

    filter_summary = "Meine Termine" if mine_mode else ("Alle Termine" if staff_raw == "Alle" else staff_raw)
    new_appointment_staff = own_staff if mine_mode or staff_raw == "Alle" else staff_raw

    return render_template(
        "staff_today.html",
        current_endpoint="staff_today",
        app_version=APP_VERSION,
        selected_date=selected_date.isoformat(),
        selected_date_label=format_day_label_de(selected_date),
        today_date=today.isoformat(),
        own_staff=own_staff,
        staff=staff_raw,
        mine_mode=mine_mode,
        bookable_staff=staff_members_for_simple_mode(db),
        staff_day_chip_dates=chip_dates,
        simple_day_items=filtered_items,
        visible_sections=visible_sections,
        next_item=next_item,
        filter_summary=filter_summary,
        reminder_items=due_reminders(limit=4),
        birthday_items=upcoming_birthdays(limit=4),
        count_total=len(all_items),
        active_staff_counts={name: len(items) for name, items in active_columns.items()},
        count_legacy=len(col_legacy),
        count_general=len(col_general),
        active_free_slots={name: quick_free_slots_for_staff(selected_date, name) for name in active_columns},
        new_appointment_staff=new_appointment_staff,
    )


@app.route("/staff/calendar")
@staff_or_admin_required
def staff_calendar():
    set_ui_world("staff")
    return redirect(url_for("calendar_view", view=request.args.get("view") or "month", date=request.args.get("date"), staff=request.args.get("staff"), mine=request.args.get("mine")))


@app.route("/staff/day/<date_value>")
@staff_or_admin_required
def staff_day_view(date_value):
    set_ui_world("staff")
    return redirect(url_for("staff_today", date=date_value, mine=1))


@app.route("/staff/appointment/new", methods=["GET", "POST"])
@staff_or_admin_required
def staff_new_appointment():
    set_ui_world("staff")
    if request.method == "GET":
        customer_id = (request.args.get("customer_id") or "").strip()
        if customer_id.isdigit():
            return redirect(
                url_for(
                    "appointments_hub",
                    customer_id=customer_id,
                    source="customer_profile",
                    appointment_at=request.args.get("appointment_at"),
                    staff=request.args.get("staff"),
                )
            )
        at_raw = (request.args.get("appointment_at") or "").strip()
        staff = (request.args.get("staff") or default_staff_for_simple_mode(get_db())).strip() or default_staff_for_simple_mode(get_db())
        parsed = _parse_dt_safe(at_raw)
        day = (parsed.date().isoformat() if parsed else datetime.now().date().isoformat())
        return redirect(url_for("calendar_view", view="day", date=day, staff=staff, mine=1))
    return appointments_hub()


@app.route("/staff/appointments")
@staff_or_admin_required
def staff_appointments_center():
    set_ui_world("staff")
    return redirect(url_for("calendar_view", view=request.args.get("view") or "month", date=request.args.get("date"), staff=request.args.get("staff"), mine=request.args.get("mine")))


@app.route("/staff/customers")
@staff_or_admin_required
def staff_customers():
    set_ui_world("staff")
    return customer_search_page()


@app.route("/staff/customers/<int:customer_id>", methods=["GET", "POST"])
@staff_or_admin_required
def staff_customer_detail(customer_id):
    set_ui_world("staff")
    return customer_detail(customer_id)


@app.route("/staff/more")
@staff_or_admin_required
def staff_more():
    set_ui_world("staff")
    return salon_reminders()


@app.route("/salon")
@login_required
def salon_home():
    if is_admin_world_session():
        return redirect(url_for("admin_dashboard"))
    set_ui_world("staff")
    redirect_args = {}
    for key in ("date", "staff", "mine"):
        value = (request.args.get(key) or "").strip()
        if value:
            redirect_args[key] = value
    return redirect(url_for("staff_today", **redirect_args))


@app.route("/salon/reminders")
@login_required
def salon_reminders():
    if is_admin_world_session():
        return redirect(url_for("customer_birthdays_page"))
    return render_template(
        "staff_more.html",
        reminder_items=due_reminders(limit=40),
        birthday_items=upcoming_birthdays(limit=20),
        current_endpoint="salon_reminders",
        app_version=APP_VERSION,
    )


@app.route("/dashboard-legacy")
@admin_required
def dashboard_legacy():
    # Legacy dashboard flow: keep the URL alive for old bookmarks,
    # but send users to the canonical admin dashboard instead of
    # maintaining a second dashboard logic path.
    return redirect(url_for("admin_dashboard"))


@app.route("/customers/search")
@login_required
def customer_search_page():
    db = get_db()
    is_admin_world = is_admin_world_session()
    q = request.args.get("q", "").strip()
    tag = request.args.get("tag", "").strip()
    scope = customer_scope_value(request.args.get("scope"), allow_all=is_admin_world)
    sort = (request.args.get("sort") or "az").strip().lower()
    if sort not in {"az", "za", "recent"}:
        sort = "az"

    base_query = """
        SELECT c.*, MAX(a.appointment_at) AS last_appointment_at
        FROM _Customers c
        LEFT JOIN appointments a ON a.customer_id = c._id
    """
    params = []
    conditions = [visible_customer_condition("c"), customer_scope_condition("c", scope)]

    if tag:
        base_query += " JOIN customer_tags t ON t.customer_id = c._id"
        conditions.append("t.tag = ?")
        params.append(tag)

    if q:
        like = f"%{q}%"
        customer_cols = customer_columns()
        search_parts = []
        for column_name in ["_name", "_firstname", "_mail", "Customer_Mobiltelefon", "Customer_PersönlichesTelefon", "Customer_Stadt"]:
            if column_name in customer_cols:
                search_parts.append(f"c.{column_name} LIKE ?")
                params.append(like)
        if search_parts:
            conditions.append("(" + " OR ".join(search_parts) + ")")

    if conditions:
        base_query += " WHERE " + " AND ".join(conditions)

    order_sql = "COALESCE(c._name, '') COLLATE NOCASE, COALESCE(c._firstname, '') COLLATE NOCASE"
    if sort == "za":
        order_sql = "COALESCE(c._name, '') COLLATE NOCASE DESC, COALESCE(c._firstname, '') COLLATE NOCASE DESC"
    elif sort == "recent":
        order_sql = "MAX(a.appointment_at) DESC, COALESCE(c._name, '') COLLATE NOCASE, COALESCE(c._firstname, '') COLLATE NOCASE"

    count_stats = exact_customer_counts(db=db)
    limit = 1000 if is_admin_world else 20
    if not is_admin_world and not q:
        customers = []
    else:
        base_query += f" GROUP BY c._id ORDER BY {order_sql} LIMIT {limit}"
        customers = [dict(row) for row in db.execute(base_query, params).fetchall()]
        attach_bonus_list_context(db, customers)
    tags = db.execute("SELECT tag, COUNT(*) AS cnt FROM customer_tags GROUP BY tag ORDER BY tag").fetchall()
    template_name = "admin_customers.html" if is_admin_world else "staff_customer_search.html"
    return render_template(
        template_name,
        customers=customers,
        q=q,
        tag=tag,
        scope=scope,
        sort=sort,
        tags=tags,
        total_customers=count_stats["total_customers"],
        active_customers=count_stats["active_customers"],
        desktop_visible_customers=count_stats["desktop_visible_customers"],
        archived_customers=count_stats["archived_customers"],
        deleted_flag_customers=count_stats["deleted_flag_customers"],
        empty_name_customers=count_stats["customers_with_empty_name"],
        shown_customers=len(customers),
        customer_search_limit=limit,
        current_endpoint="customer_search_page",
        app_version=APP_VERSION,
    )


@app.route("/admin")
@admin_required
def admin_home():
    # Compatibility alias: keep /admin as a redirect to the canonical dashboard.
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/dashboard")
@admin_required
def admin_dashboard():
    set_ui_world("admin")
    db = get_db()
    today = datetime.now().date()
    next_week = today + timedelta(days=7)
    stats = dashboard_stats()
    counts = db.execute(
        """
        SELECT
            SUM(CASE WHEN DATE(appointment_at) = DATE(?) THEN 1 ELSE 0 END) AS today_count,
            SUM(CASE WHEN DATE(appointment_at) BETWEEN DATE(?) AND DATE(?) THEN 1 ELSE 0 END) AS week_count
        FROM appointments
        """,
        (today.isoformat(), today.isoformat(), next_week.isoformat()),
    ).fetchone()
    birthdays_today = db.execute(
        "SELECT COUNT(*) AS cnt FROM _Customers WHERE strftime('%m-%d', _birthdate) = strftime('%m-%d', ?)",
        (today.isoformat(),),
    ).fetchone()
    upcoming = next_appointments(limit=14)
    due_items = due_reminders(limit=14)
    return render_template(
        "admin_dashboard.html",
        stats=stats,
        upcoming=upcoming,
        due_items=due_items,
        staff_counts=staff_dashboard_counts(),
        today_items=today_appointments(limit=20),
        now=datetime.now(),
        today_count=int((counts["today_count"] if counts and counts["today_count"] is not None else 0)),
        week_count=int((counts["week_count"] if counts and counts["week_count"] is not None else 0)),
        birthdays_today=int((birthdays_today["cnt"] if birthdays_today and birthdays_today["cnt"] is not None else 0)),
        current_endpoint="admin_dashboard",
        app_version=APP_VERSION,
    )


@app.route("/admin/calendar")
@admin_required
def admin_calendar_alias():
    set_ui_world("admin")
    # Legacy alias: canonical admin calendar path is /calendar.
    return redirect(url_for("calendar_view", view=request.args.get("view") or "month", date=request.args.get("date"), staff=request.args.get("staff") or "Alle"))


@app.route("/admin/customers")
@admin_required
def admin_customers_alias():
    set_ui_world("admin")
    return customer_search_page()


@app.route("/admin/appointments")
@admin_required
def admin_appointments_alias():
    set_ui_world("admin")
    # Legacy alias: canonical admin appointment hub is /appointments.
    return redirect(url_for("appointments_hub", appointment_at=request.args.get("appointment_at"), customer_id=request.args.get("customer_id"), staff=request.args.get("staff"), source=request.args.get("source")))


@app.route("/admin/push")
@admin_required
def admin_push_alias():
    set_ui_world("admin")
    return redirect(url_for("admin_settings"))


@app.route("/admin/templates", methods=["GET", "POST"])
@app.route("/admin/templates/", methods=["GET", "POST"])
@admin_required
def admin_templates_alias():
    set_ui_world("admin")
    return templates_view()


@app.route("/admin/backup", methods=["GET", "POST"])
@admin_required
def admin_backup_alias():
    set_ui_world("admin")
    # Legacy admin tools path: canonical backup/export screen lives at /database-tools.
    return database_tools()


@app.route("/admin/staff")
@admin_required
def admin_staff_alias():
    set_ui_world("admin")
    return staff_management()


@app.route("/admin/customers/<int:customer_id>", methods=["GET", "POST"])
@admin_required
def admin_customer_detail_alias(customer_id):
    set_ui_world("admin")
    return customer_detail(customer_id)


@app.route("/admin/automation")
@admin_required
def admin_automation():
    set_ui_world("admin")
    db = get_db()
    mail_status = mail_status_summary()
    email_sent_today_row = db.execute(
        "SELECT COUNT(*) AS cnt FROM email_log WHERE substr(sent_at, 1, 10) = ? AND status = 'sent'",
        (local_wall_now(APP_TIMEZONE).date().isoformat(),),
    ).fetchone()
    email_sent_today = int(email_sent_today_row["cnt"] or 0) if email_sent_today_row else 0
    latest_mail = db.execute(
        "SELECT recipient, email_type, status, sent_at, error_message FROM email_log ORDER BY sent_at DESC LIMIT 1"
    ).fetchone()
    last_mail_error = db.execute(
        "SELECT error_message, sent_at FROM email_log WHERE COALESCE(status, '') = 'error' AND COALESCE(error_message, '') <> '' ORDER BY sent_at DESC LIMIT 1"
    ).fetchone()
    recent_logs = db.execute(
        "SELECT email_type, recipient, status, sent_at, error_message FROM email_log ORDER BY sent_at DESC LIMIT 20"
    ).fetchall()
    return render_template(
        "admin_automation.html",
        automation=get_automation_status(),
        mail_status=mail_status,
        email_sent_today=email_sent_today,
        latest_mail=latest_mail,
        last_mail_error=last_mail_error,
        recent_logs=recent_logs,
        scheduler_enabled=ENABLE_SCHEDULER and not SAFE_MODE,
        safe_mode=SAFE_MODE,
        current_endpoint="admin_automation",
        app_version=APP_VERSION,
    )


@app.route("/admin/automation/run-birthday", methods=["POST"])
@admin_required
def admin_run_birthday():
    result = run_birthday_job()
    flash(result.get("message") or f"Geburtstagsjob: geprüft={result.get('checked', 0)}, gesendet={result.get('sent', 0)}, Fehler={result.get('errors', 0)}")
    return redirect(url_for("admin_automation"))


@app.route("/admin/automation/run-appointments", methods=["POST"])
@admin_required
def admin_run_appointments():
    result = run_appointment_job()
    flash(result.get("message") or f"Terminerinnerung: geprüft={result.get('checked', 0)}, gesendet={result.get('sent', 0)}, Fehler={result.get('errors', 0)}")
    return redirect(url_for("admin_automation"))


@app.route("/admin/automation/run-all", methods=["POST"])
@admin_required
def admin_run_all_automation():
    try:
        result = run_automation_if_due(force=True)
        flash(result.get("summary") or "Automatiklauf wurde übersprungen oder gesperrt.")
    except Exception as exc:
        flash(f"Automationen fehlgeschlagen: {exc}")
    return redirect(url_for("admin_automation"))


@app.route("/admin/automation/test-email", methods=["POST"])
@admin_required
def admin_test_email():
    if not automatic_sending_allowed():
        flash("E-Mail-Versand ist bis zur Freigabe gesperrt.")
        return redirect(url_for("admin_automation"))
    to_email = (request.form.get("to_email") or "").strip()
    if not to_email:
        flash("Bitte eine Test-E-Mail-Adresse eingeben.")
        return redirect(url_for("admin_automation"))
    if not mail_ready():
        flash("E-Mail-Versand ist nicht konfiguriert.")
        return redirect(url_for("admin_automation"))
    subject = "Salon Karola Testmail"
    body = "Diese Testmail bestätigt, dass der E-Mail-Versand funktioniert."
    try:
        send_email(to_email, subject, body)
        log_email(None, "test_email", subject, body, to_email, "sent")
        flash(f"Testmail wurde an {to_email} gesendet.")
    except Exception as exc:
        log_email(None, "test_email", subject, body, to_email, "error", str(exc))
        flash(f"Testmail fehlgeschlagen: {exc}")
    return redirect(url_for("admin_automation"))


@app.route("/admin/settings")
@admin_required
def admin_settings():
    set_ui_world("admin")
    return render_template(
        "admin_settings.html",
        current_endpoint="admin_settings",
        app_version=APP_VERSION,
    )


@app.route("/admin/customer-audit")
@admin_required
def admin_customer_audit():
    set_ui_world("admin")
    db = get_db()
    audit = customer_audit_snapshot(db=db, latest_limit=25, duplicate_limit=25)
    return render_template(
        "customer_audit.html",
        audit=audit,
        total_customers=audit["visible_customer_count"],
        current_endpoint="customer_search_page",
        app_version=APP_VERSION,
    )


@app.route("/api/customers/quick-search")
@login_required
def customer_quick_search():
    q = request.args.get("q", "").strip()
    in_admin_world = is_admin_world_session()
    scope = customer_scope_value(request.args.get("scope"), allow_all=in_admin_world)
    items = []
    db = get_db()
    for row in customer_search_results(q, limit=12, scope=scope):
        mobile = (row["mobile_phone"] or "").strip() if "mobile_phone" in row.keys() else ""
        phone = (row["phone_phone"] or "").strip() if "phone_phone" in row.keys() else ""
        primary_phone = mobile or phone
        bonus_list = bonus_list_context_for_customer(db, row)
        items.append(
            {
                "id": row["_id"],
                "name": customer_full_name(row),
                "phone": primary_phone,
                "email": row["_mail"] or "",
                "detail_url": (url_for("customer_detail", customer_id=row["_id"]) if in_admin_world else url_for("staff_customer_detail", customer_id=row["_id"])),
                "new_appointment_url": (url_for("appointments_hub", customer_id=row["_id"]) if in_admin_world else url_for("staff_new_appointment", customer_id=row["_id"])),
                "call_url": phone_href(primary_phone) if primary_phone else "",
                "whatsapp_url": whatsapp_link(row),
                "bonus": bonus_list,
            }
        )
    return json_no_store({"ok": True, "items": items})


@app.route("/api/customers/count")
@login_required
def customer_count_api():
    db = get_db()
    audit = customer_audit_snapshot(db=db, latest_limit=1, duplicate_limit=1)
    target_status = active_database_target_status(db=db, target_count=402)
    count_stats = exact_customer_counts(db=db)
    payload = {
        "ok": True,
        "count": count_stats["desktop_visible_customers"],
        "total_customers": count_stats["total_customers"],
        "active_customers": count_stats["active_customers"],
        "archived_customers": count_stats["archived_customers"],
        "deleted_customers": count_stats["deleted_flag_customers"],
        "deleted_flag_customers": count_stats["deleted_flag_customers"],
        "customers_with_empty_name": count_stats["customers_with_empty_name"],
        "customers_with_phone": count_stats["customers_with_phone"],
        "customers_without_phone": count_stats["customers_without_phone"],
        "desktop_visible_customers": count_stats["desktop_visible_customers"],
        "desktop_hidden_customers": count_stats["desktop_hidden_customers"],
        "raw_customer_rows": audit["raw_customer_rows"],
        "hidden_customer_rows": audit["hidden_customer_rows"],
        "database_path": str(DB_PATH),
        "database_path_absolute": DB_PATH.is_absolute(),
        "database_within_render_disk_mount": bool(detect_render_disk_mount(DB_PATH)),
        "detected_render_disk_mount": str(detect_render_disk_mount(DB_PATH) or ""),
        "db_size": (DB_PATH.stat().st_size if DB_PATH.exists() else 0),
        "target_count_matches_402": target_status["target_count_matches"],
        "target_customer_count": target_status["target_customer_count"],
        "warning": target_status["warning"],
        "app_version": APP_VERSION,
    }
    return json_no_store(payload)


@app.route("/api/customers/latest")
@login_required
def customer_latest_api():
    db = get_db()
    items = latest_customer_rows(limit=10, db=db, scope="all")
    archived_items = latest_archived_customer_rows(limit=10, db=db)
    payload = {
        "ok": True,
        "count": len(items),
        "items": items,
        "archived_items": archived_items,
        "database_path": str(DB_PATH),
        "app_version": APP_VERSION,
    }
    return json_no_store(payload)


@app.route("/api/customers/search")
@login_required
def customer_search_alias():
    q = request.args.get("q", "").strip()
    scope = customer_scope_value(request.args.get("scope"), allow_all=is_admin_world_session())
    limit_raw = (request.args.get("limit") or "").strip()
    try:
        limit = int(limit_raw) if limit_raw else 20
    except Exception:
        limit = 20
    limit = max(1, min(limit, 50))
    items = []
    for row in customer_search_results(q, limit=limit, scope=scope):
        mobile = (row["mobile_phone"] or "").strip() if "mobile_phone" in row.keys() else ""
        phone = (row["phone_phone"] or "").strip() if "phone_phone" in row.keys() else ""
        primary_phone = mobile or phone
        items.append(
            {
                "id": row["_id"],
                "firstname": row["_firstname"] or "",
                "lastname": row["_name"] or "",
                "name": customer_full_name(row),
                "email": row["_mail"] or "",
                "phone": primary_phone,
                "mobile": mobile,
            }
        )
    return json_no_store(
        {
            "ok": True,
            "items": items,
            "query": q,
            "scope": scope,
            "limit": limit,
            "database_path": str(DB_PATH),
            "app_version": APP_VERSION,
        }
    )


@app.route("/api/customers")
@login_required
def customer_search_collection_api():
    return customer_search_alias()


@app.route("/api/customers/debug-list")
@admin_required
def customer_debug_list_api():
    db = get_db()
    rows = all_customer_debug_rows(db=db)
    desktop_hidden = [row for row in rows if not row["visible_in_desktop_list"]]
    payload = {
        "ok": True,
        "route_usage": {
            "desktop_list_route": "/admin/customers",
            "mobile_list_route": "/staff/customers",
            "desktop_search_mode": "server-rendered SQL query",
            "mobile_live_search_api": "/api/customers/quick-search",
            "shared_search_api": "/api/customers/search",
        },
        "database_path": str(DB_PATH),
        "app_version": APP_VERSION,
        "counts": exact_customer_counts(db=db),
        "items": rows,
        "latest_20": rows[-20:],
        "empty_name_customers": [row for row in rows if row["empty_name"]][:20],
        "without_phone_customers": [row for row in rows if not row["has_phone"]][:20],
        "desktop_hidden_customers": desktop_hidden[:20],
        "missing_from_desktop_ids": [row["id"] for row in desktop_hidden],
        "missing_from_desktop_customers": desktop_hidden[:20],
    }
    return json_no_store(payload)


@app.route("/api/calendar/month")
@login_required
def api_calendar_month():
    year_raw = (request.args.get("year") or "").strip()
    month_raw = (request.args.get("month") or "").strip()
    try:
        year = int(year_raw)
        month = int(month_raw)
        if not (1 <= month <= 12):
            raise ValueError
    except Exception:
        today = datetime.now().date()
        year = today.year
        month = today.month

    month_start = datetime(year, month, 1).date()
    month_end = (month_start + timedelta(days=32)).replace(day=1)
    rows = get_db().execute(
        """
        SELECT substr(appointment_at, 1, 10) AS day_key,
               COALESCE(staff_name, ?) AS staff_name,
               COUNT(*) AS cnt
        FROM appointments
        WHERE appointment_at >= ? AND appointment_at < ?
        GROUP BY substr(appointment_at, 1, 10), COALESCE(staff_name, ?)
        ORDER BY day_key ASC
        """,
        (get_default_staff(get_db()), month_start.isoformat(), month_end.isoformat(), get_default_staff(get_db())),
    ).fetchall()

    active_staff = get_staff_options(get_db())
    days = {}
    for row in rows:
        day_key = (row["day_key"] or "").strip()
        if not day_key:
            continue
        days.setdefault(day_key, {"date": day_key, "total": 0, "staff": {name: 0 for name in active_staff}})
        cnt = int(row["cnt"] or 0)
        days[day_key]["total"] += cnt
        staff_name = (row["staff_name"] or "").strip()
        if staff_name in days[day_key]["staff"]:
            days[day_key]["staff"][staff_name] += cnt

    return json_no_store({"ok": True, "year": year, "month": month, "days": list(days.values())})


@app.route("/api/calendar/day")
@login_required
def api_calendar_day():
    selected_date = parse_iso_date(request.args.get("date"))
    active_staff = get_staff_options(get_db())
    staff = (request.args.get("staff") or "all").strip()
    if staff.lower() != "all" and staff not in active_staff:
        staff = "all"

    rows = appointments_for_day(selected_date, "Alle", limit=220, db=get_db())
    items_by_staff = {name: [] for name in active_staff}
    legacy_items = []
    for item in rows:
        staff_name = (item.get("staff_name") or "").strip().lower()
        payload_item = {
            "id": item["id"],
            "time": item.get("time_label") or "--:--",
            "appointment_at": item.get("appointment_label") or "",
            "customer_name": item.get("customer_name") or "Termin",
            "service": item.get("service_label") or "Termin",
            "status": item.get("status") or "geplant",
            "staff_name": staff_display_name(item.get("staff_name"), default=get_default_staff(get_db())),
            "notes": item.get("notes_short") or "",
            "call_url": item.get("call_url") or "",
            "whatsapp_url": item.get("whatsapp_url") or "",
            "edit_url": item.get("edit_url") or "",
        }
        raw_staff_name = (item.get("staff_name") or "").strip()
        if raw_staff_name in items_by_staff:
            items_by_staff[raw_staff_name].append(payload_item)
        else:
            legacy_items.append(payload_item)

    hours = opening_hours_for_date(selected_date)
    opening = {"open": bool(hours), "start": (hours[0] if hours else ""), "end": (hours[1] if hours else "")}
    if staff.lower() != "all":
        items_by_staff = {name: values if name == staff else [] for name, values in items_by_staff.items()}
        legacy_items = []
    return json_no_store({"ok": True, "date": selected_date.isoformat(), "opening": opening, "staff": items_by_staff, "legacy": legacy_items})


@app.route("/api/appointments", methods=["POST"])
@login_required
def api_create_appointment():
    try:
        payload = request.get_json(silent=True) or {}
        db = get_db()
        selected_date = (payload.get("date") or "").strip()
        selected_time = (payload.get("time") or "").strip()
        appointment_at = f"{selected_date}T{selected_time}" if selected_date and selected_time else ""
        if not _parse_dt_safe(appointment_at):
            return jsonify({"ok": False, "error": "Bitte Datum und Uhrzeit angeben."}), 400

        staff_name = _normalize_staff_name(payload.get("staff_name"), default=get_default_staff(db), db=db)
        selected_services = normalize_service_selection(payload.get("services") or payload.get("service_codes") or [])
        service_summary = service_summary_from_selection(selected_services) or (payload.get("service") or "Termin")
        title = service_summary or "Termin"
        notes = (payload.get("note") or payload.get("notes") or "").strip()
        reminder_hours = _safe_int(payload.get("reminder_hours") or 24, default=24, minimum=0, maximum=720)

        customer_id_raw = str(payload.get("customer_id") or "").strip()
        manual_name = (payload.get("manual_name") or "").strip()
        manual_phone = (payload.get("manual_phone") or "").strip()
        manual_email = (payload.get("manual_email") or "").strip()
        manual_firstname = ""
        manual_lastname = ""
        customer_id = None

        if customer_id_raw.isdigit():
            check_row = db.execute("SELECT _id FROM _Customers WHERE _id = ? LIMIT 1", (int(customer_id_raw),)).fetchone()
            if check_row:
                customer_id = int(customer_id_raw)

        if customer_id is None:
            if not manual_name:
                return jsonify({"ok": False, "error": "Bitte Kunde auswählen oder manuell eintragen."}), 400
            parts = [part for part in manual_name.split(" ") if part.strip()]
            manual_firstname = parts[0] if parts else manual_name
            manual_lastname = " ".join(parts[1:]) if len(parts) > 1 else "(manuell)"
            customer_id = ensure_manual_placeholder_customer(db)

        duration_minutes, processing_minutes = service_time_defaults(selected_services)
        actor_name = session.get("staff_name") or session.get("admin_username") or staff_name

        db.execute(
            """
            INSERT INTO appointments(customer_id, title, appointment_at, notes, reminder_hours, created_at, status, staff_name, created_by, updated_at, manual_firstname, manual_lastname, manual_phone, manual_email, service_codes, service_summary, duration_minutes, processing_minutes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                customer_id,
                title,
                appointment_at,
                notes,
                reminder_hours,
                datetime.now().isoformat(timespec="seconds"),
                "geplant",
                staff_name,
                actor_name,
                datetime.now().isoformat(timespec="seconds"),
                manual_firstname,
                manual_lastname,
                manual_phone,
                manual_email,
                ",".join(selected_services),
                service_summary,
                duration_minutes,
                processing_minutes,
            ),
        )
        appt_id = int(db.execute("SELECT last_insert_rowid() AS id").fetchone()["id"])
        db.commit()
        return jsonify({"ok": True, "id": appt_id, "message": "Termin gespeichert."})
    except Exception as exc:
        try:
            app.logger.exception("Termin speichern fehlgeschlagen", exc_info=exc)
        except Exception:
            pass
        return jsonify({"ok": False, "error": safe_user_error()}), 500


@app.route("/api/appointments/<int:appointment_id>", methods=["PATCH"])
@login_required
def api_update_appointment(appointment_id):
    return _api_move_appointment_internal(appointment_id, allow_partial=True)


@app.route("/api/appointments/<int:appointment_id>/move", methods=["POST", "PATCH"])
@login_required
def api_move_appointment(appointment_id):
    return _api_move_appointment_internal(appointment_id, allow_partial=False)


@app.route("/api/appointments/<int:appointment_id>/delete", methods=["POST"])
@login_required
def api_delete_appointment(appointment_id):
    try:
        payload = request.get_json(silent=True) or {}
        if str(payload.get("confirm") or "").strip().lower() not in {"yes", "true", "1"}:
            return jsonify({"ok": False, "error": "Loeschen wurde nicht bestaetigt."}), 400
        db = get_db()
        row = db.execute(
            "SELECT id, customer_id, appointment_at, staff_name, title, service_summary, manual_firstname, manual_lastname FROM appointments WHERE id = ? LIMIT 1",
            (appointment_id,),
        ).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "Termin nicht gefunden."}), 404
        db.execute("DELETE FROM appointments WHERE id = ?", (appointment_id,))
        db.commit()
        return jsonify(
            {
                "ok": True,
                "id": appointment_id,
                "message": "Termin wurde geloescht.",
                "appointment_at": row["appointment_at"] or "",
                "staff_name": row["staff_name"] or "",
            }
        )
    except Exception as exc:
        try:
            app.logger.exception("Termin loeschen fehlgeschlagen", exc_info=exc)
        except Exception:
            pass
        return jsonify({"ok": False, "error": safe_user_error()}), 500


def _api_move_appointment_internal(appointment_id, allow_partial=False):
    try:
        payload = request.get_json(silent=True) or {}
        db = get_db()
        row = db.execute("SELECT id, customer_id, appointment_at, staff_name, status FROM appointments WHERE id = ? LIMIT 1", (appointment_id,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "Termin nicht gefunden."}), 404

        old_at = str(row["appointment_at"] or "")
        old_date = old_at[:10] if len(old_at) >= 10 else ""
        old_time = old_at[11:16] if len(old_at) >= 16 else ""
        date_value = (payload.get("date") or old_date).strip()
        time_value = (payload.get("time") or old_time).strip()
        if not allow_partial and (not date_value or not time_value):
            return jsonify({"ok": False, "error": "Bitte Datum und Uhrzeit angeben."}), 400
        appointment_at = f"{date_value}T{time_value}" if date_value and time_value else old_at
        if not _parse_dt_safe(appointment_at):
            return jsonify({"ok": False, "error": "Ungültiges Datum oder Uhrzeit."}), 400

        staff_name = _normalize_staff_name(payload.get("staff_name") or row["staff_name"], default=get_default_staff(db), db=db)
        status = (payload.get("status") or row["status"] or "geplant").strip() or "geplant"
        if status not in {"geplant", "bestaetigt", "erledigt", "nicht erschienen", "storniert"}:
            status = "geplant"
        if appointment_conflict_exists(appointment_id, appointment_at, staff_name, customer_id=row["customer_id"], db=db):
            return jsonify({"ok": False, "error": "Fuer diese Kundin gibt es bereits einen Termin zur gleichen Zeit."}), 409

        db.execute(
            """
            UPDATE appointments
            SET appointment_at = ?, staff_name = ?, status = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                appointment_at,
                staff_name,
                status,
                datetime.now().isoformat(timespec="seconds"),
                appointment_id,
            ),
        )
        db.commit()
        return jsonify({"ok": True, "id": appointment_id, "message": "Termin wurde aktualisiert.", "appointment_at": appointment_at, "staff_name": staff_name})
    except Exception as exc:
        try:
            app.logger.exception("Termin verschieben fehlgeschlagen", exc_info=exc)
        except Exception:
            pass
        return jsonify({"ok": False, "error": safe_user_error()}), 500


@app.route("/customers/birthdays")
@login_required
def customer_birthdays_page():
    return render_template(
        "customer_birthdays.html",
        birthdays=upcoming_birthdays(limit=60),
        current_endpoint="customer_birthdays_page",
        app_version=APP_VERSION,
    )


@app.route("/customers/inactive")
@login_required
def customer_inactive_page():
    return render_template(
        "customer_inactive.html",
        inactive=inactive_customers(limit=80),
        current_endpoint="customer_inactive_page",
        app_version=APP_VERSION,
    )


@app.route("/qr-kundenkarte", methods=["GET", "POST"])
@app.route("/neukunde", methods=["GET", "POST"])
def qr_customer_card():
    form_data = {}
    errors = []
    success_message = ""
    duplicate_message = ""

    if request.method == "POST":
        if request.form.get("website", "").strip():
            success_message = "Vielen Dank! Ihre Daten wurden erfolgreich an Salon Karola übermittelt."
        elif public_qr_rate_limited():
            errors.append("Bitte versuchen Sie es in ein paar Minuten erneut.")
        else:
            form_data, errors = validate_qr_customer_form(request.form)
            if not errors:
                db = get_db()
                phone_key = customer_phone_match_key(form_data["phone"])
                existing_customer = find_customer_by_phone_key(db, phone_key)
                if existing_customer:
                    if update_qr_customer_address(db, existing_customer["_id"], form_data):
                        db.commit()
                    token = ensure_customer_bonus_card(db, existing_customer["_id"])
                    db.commit()
                    if form_data["save_bonuscard_on_device"]:
                        if qr_customer_name_matches(existing_customer, form_data) and token:
                            return redirect(url_for("bonus_card_public", token=token))
                        duplicate_message = "Die eingegebenen Daten konnten nicht eindeutig zugeordnet werden. Bitte fragen Sie kurz im Salon nach Ihrer digitalen Bonuscard."
                    else:
                        success_message = "Vielen Dank! Ihre Daten wurden an Salon Karola übermittelt."
                        form_data = {}
                else:
                    customer_id = insert_qr_customer(db, form_data)
                    token = ensure_customer_bonus_card(db, customer_id)
                    db.commit()
                    if form_data["save_bonuscard_on_device"] and token:
                        return redirect(url_for("bonus_card_public", token=token))
                    success_message = "Vielen Dank! Ihre Daten wurden erfolgreich an Salon Karola übermittelt."
                    form_data = {}

    return render_template(
        "qr_customer_card.html",
        form=form_data,
        errors=errors,
        success_message=success_message,
        duplicate_message=duplicate_message,
        current_endpoint="qr_customer_card",
        app_version=APP_VERSION,
    )


@app.route("/bonuscard/<token>", methods=["GET"])
def bonus_card_public(token):
    token = (token or "").strip()[:180]
    customer = None
    if token:
        customer = get_db().execute(
            f"""
            SELECT _id, _firstname, bonus_card_token, bonus_visits, bonus_rewards_redeemed
            FROM _Customers
            WHERE bonus_card_token = ?
              AND {visible_customer_condition('_Customers')}
            LIMIT 1
            """,
            (token,),
        ).fetchone()

    next_appointment = customer_next_appointment(get_db(), customer["_id"]) if customer else None
    status_code = 200 if customer else 404
    return render_template(
        "bonus_card_public.html",
        bonus_card=public_bonus_card_context(customer, next_appointment=next_appointment) if customer else None,
        bonus_card_manifest_url=url_for("bonus_card_manifest", token=token) if customer else "",
        confirm_qr_url=bonus_confirm_qr_url(token) if customer else "",
        confirm_url=bonus_confirm_url(token) if customer else "",
        current_endpoint="bonus_card_public",
        app_version=APP_VERSION,
    ), status_code


@app.route("/admin/bonus/confirm/<token>", methods=["GET", "POST"])
@login_required
def bonus_confirm(token):
    db = get_db()
    customer = load_bonus_customer_by_token(db, token)
    if not customer:
        flash("Diese Bonuscard wurde nicht gefunden.")
        return redirect(url_for("customer_search_page"))

    if request.method == "POST":
        success, message = confirm_bonus_visit(db, customer, stamped_by=bonus_actor_name())
        db.commit()
        flash(message)
        return redirect(url_for("bonus_confirm", token=token))

    customer = load_bonus_customer_by_token(db, token)
    bonus_card = bonus_card_detail_context(db, customer)
    return render_template(
        "bonus_confirm.html",
        customer=customer,
        bonus_card=bonus_card,
        current_endpoint="bonus_confirm",
        app_version=APP_VERSION,
    )


@app.route("/customer/new", methods=["GET", "POST"])
@login_required
def customer_new():
    if not is_admin_session():
        flash("Neue Kunden legt Sven/Admin im Verwaltungsbereich an.")
        return redirect(url_for("customer_search_page"))
    if request.method == "POST":
        db = get_db()
        phone_column = customer_personal_phone_column()
        cur = db.execute(
            f"""
            INSERT INTO _Customers(_name, _firstname, _mail, _birthdate, _notes, Customer_Adresse, "{phone_column}", Customer_Mobiltelefon, Customer_Postleitzahl, Customer_Stadt)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                request.form.get("name", "").strip(),
                request.form.get("firstname", "").strip(),
                request.form.get("mail", "").strip(),
                request.form.get("birthdate") or None,
                request.form.get("notes", "").strip(),
                request.form.get("address", "").strip(),
                request.form.get("phone", "").strip(),
                request.form.get("mobile", "").strip(),
                request.form.get("zip", "").strip(),
                request.form.get("city", "").strip(),
            ),
        )
        db.commit()
        ensure_customer_bonus_card(db, cur.lastrowid)
        db.commit()
        save_tags(cur.lastrowid, request.form.get("tags", ""))
        flash("Kontakt wurde hinzugefuegt.")
        return redirect(url_for("customer_detail", customer_id=cur.lastrowid))
    return render_template("customer_form.html", customer=None, appointments=[], logs=[], tags_text="", wa_link="", current_endpoint="customer_new", customer_status="neu", app_version=APP_VERSION)


def customer_delete_backup_path():
    return BACKUP_DIR / f"salon_karola_before_customer_delete_feature_{datetime.now().strftime('%Y%m%d_%H%M%S')}.db"


def backup_before_customer_delete_feature():
    if not DB_PATH.exists():
        return None
    if not ensure_backup_dir_available():
        raise RuntimeError("Backup vor Kundenlöschung fehlgeschlagen: Backup-Ordner ist nicht verfügbar.")
    backup_path = customer_delete_backup_path()
    shutil.copy2(DB_PATH, backup_path)
    return backup_path


def customer_management_row(customer_id, db=None):
    conn = db or get_db()
    row = conn.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not row:
        return None
    if (row["_name"] or "").strip() == MANUAL_PLACEHOLDER_LASTNAME:
        return None
    return row


def customer_appointment_count(customer_id, db=None):
    conn = db or get_db()
    row = conn.execute("SELECT COUNT(*) AS cnt FROM appointments WHERE customer_id = ?", (customer_id,)).fetchone()
    return int(row["cnt"] or 0) if row else 0


def customer_management_context(customer, db=None):
    conn = db or get_db()
    customer_id = int(customer["_id"])
    return {
        "customer_id": customer_id,
        "name": customer_full_name(customer),
        "phone": customer_phone(customer),
        "email": (customer["_mail"] or "").strip(),
        "appointment_count": customer_appointment_count(customer_id, db=conn),
        "is_archived": customer_is_archived_row(customer),
        "status_label": customer_lifecycle_label(customer),
    }


def archive_customer_record(customer_id, db=None):
    conn = db or get_db()
    customer = customer_management_row(customer_id, db=conn)
    if not customer:
        raise ValueError("Kontakt nicht gefunden.")
    now_value = datetime.now().isoformat(timespec="seconds")
    conn.execute(
        "UPDATE _Customers SET is_archived = 1, archived_at = COALESCE(archived_at, ?) WHERE _id = ?",
        (now_value, customer_id),
    )
    return customer_management_context(customer, db=conn)


def restore_customer_record(customer_id, db=None):
    conn = db or get_db()
    customer = customer_management_row(customer_id, db=conn)
    if not customer:
        raise ValueError("Kontakt nicht gefunden.")
    conn.execute(
        "UPDATE _Customers SET is_archived = 0, archived_at = NULL WHERE _id = ?",
        (customer_id,),
    )
    return customer_management_context(customer, db=conn)


def permanently_delete_customer_record(customer_id, db=None):
    conn = db or get_db()
    customer = customer_management_row(customer_id, db=conn)
    if not customer:
        raise ValueError("Kontakt nicht gefunden.")
    backup_path = backup_before_customer_delete_feature()
    placeholder_id = ensure_manual_placeholder_customer(conn)
    now_value = datetime.now().isoformat(timespec="seconds")
    customer_name = customer_full_name(customer) or "Gelöschter Kunde"
    note_suffix = "Kunde wurde gelöscht."
    conn.execute(
        """
        UPDATE appointments
        SET customer_id = ?,
            manual_firstname = CASE WHEN TRIM(COALESCE(manual_firstname, '')) <> '' THEN manual_firstname ELSE ? END,
            manual_lastname = CASE WHEN TRIM(COALESCE(manual_lastname, '')) <> '' THEN manual_lastname ELSE ? END,
            manual_phone = CASE WHEN TRIM(COALESCE(manual_phone, '')) <> '' THEN manual_phone ELSE ? END,
            manual_email = CASE WHEN TRIM(COALESCE(manual_email, '')) <> '' THEN manual_email ELSE ? END,
            notes = CASE
                WHEN INSTR(COALESCE(notes, ''), ?) > 0 THEN notes
                WHEN TRIM(COALESCE(notes, '')) = '' THEN ?
                ELSE notes || CHAR(10) || CHAR(10) || ?
            END,
            updated_at = ?
        WHERE customer_id = ?
        """,
        (
            placeholder_id,
            (customer["_firstname"] or "").strip() or customer_name,
            (customer["_name"] or "").strip() or "Gelöscht",
            customer_phone(customer),
            (customer["_mail"] or "").strip(),
            note_suffix,
            note_suffix,
            note_suffix,
            now_value,
            customer_id,
        ),
    )
    conn.execute("DELETE FROM bonus_stamps WHERE customer_id = ?", (customer_id,))
    conn.execute("DELETE FROM customer_tags WHERE customer_id = ?", (customer_id,))
    conn.execute("UPDATE email_log SET customer_id = NULL WHERE customer_id = ?", (customer_id,))
    conn.execute("DELETE FROM _Customers WHERE _id = ?", (customer_id,))
    return {
        "name": customer_name,
        "appointment_count": customer_appointment_count(customer_id, db=conn),
        "backup_path": str(backup_path) if backup_path else "",
    }


def customer_management_response(ok, message, customer_id, *, next_url="", status=200, extra=None):
    payload = {"ok": bool(ok), "message": message, "customer_id": int(customer_id)}
    if extra:
        payload.update(extra)
    if request.path.startswith("/api/"):
        return json_no_store(payload, status=status)
    flash(message)
    return redirect(next_url or request.form.get("next") or request.referrer or url_for("customer_search_page"))


@app.route("/admin/customers/<int:customer_id>/archive", methods=["POST"])
@app.route("/api/admin/customers/<int:customer_id>/archive", methods=["POST"])
@admin_required
def admin_customer_archive(customer_id):
    db = get_db()
    try:
        info = archive_customer_record(customer_id, db=db)
        db.commit()
    except ValueError as exc:
        return customer_management_response(False, str(exc), customer_id, status=404)
    message = "Kunde wurde archiviert."
    return customer_management_response(
        True,
        message,
        customer_id,
        extra={"appointment_count": info["appointment_count"], "status": "archived"},
    )


@app.route("/admin/customers/<int:customer_id>/restore", methods=["POST"])
@app.route("/api/admin/customers/<int:customer_id>/restore", methods=["POST"])
@admin_required
def admin_customer_restore(customer_id):
    db = get_db()
    try:
        info = restore_customer_record(customer_id, db=db)
        db.commit()
    except ValueError as exc:
        return customer_management_response(False, str(exc), customer_id, status=404)
    message = "Kunde wurde wiederhergestellt."
    return customer_management_response(
        True,
        message,
        customer_id,
        extra={"appointment_count": info["appointment_count"], "status": "active"},
    )


@app.route("/admin/customers/<int:customer_id>/delete", methods=["POST"])
@app.route("/api/admin/customers/<int:customer_id>/delete", methods=["POST"])
@admin_required
def admin_customer_delete(customer_id):
    db = get_db()
    customer = customer_management_row(customer_id, db=db)
    if not customer:
        return customer_management_response(False, "Kontakt nicht gefunden.", customer_id, status=404)
    appointment_count = customer_appointment_count(customer_id, db=db)
    confirm_delete = (request.form.get("confirm_delete") or "").strip().lower() in {"1", "true", "yes", "on"}
    if not confirm_delete:
        return customer_management_response(
            False,
            "Kundenlöschung wurde nicht bestätigt.",
            customer_id,
            status=400,
            extra={"appointment_count": appointment_count},
        )
    try:
        delete_info = permanently_delete_customer_record(customer_id, db=db)
        db.commit()
    except ValueError as exc:
        return customer_management_response(False, str(exc), customer_id, status=404)
    next_url = request.form.get("next") or url_for("customer_search_page", scope="active")
    if request.path.startswith("/api/"):
        next_url = ""
    return customer_management_response(
        True,
        "Kunde wurde endgültig gelöscht. Termine wurden anonymisiert.",
        customer_id,
        next_url=next_url,
        extra={
            "appointment_count": appointment_count,
            "appointments_anonymized": appointment_count,
            "backup_path": delete_info["backup_path"],
            "status": "deleted",
        },
    )


@app.route("/customer/<int:customer_id>", methods=["GET", "POST"])
@login_required
def customer_detail(customer_id):
    db = get_db()
    if request.method == "POST":
        phone_column = customer_personal_phone_column()
        db.execute(
            f"""
            UPDATE _Customers
            SET _name=?, _firstname=?, _mail=?, _birthdate=?, _notes=?,
                Customer_Adresse=?, "{phone_column}"=?, Customer_Mobiltelefon=?, Customer_Postleitzahl=?, Customer_Stadt=?
            WHERE _id=?
            """,
            (
                request.form.get("name", "").strip(),
                request.form.get("firstname", "").strip(),
                request.form.get("mail", "").strip(),
                request.form.get("birthdate") or None,
                request.form.get("notes", "").strip(),
                request.form.get("address", "").strip(),
                request.form.get("phone", "").strip(),
                request.form.get("mobile", "").strip(),
                request.form.get("zip", "").strip(),
                request.form.get("city", "").strip(),
                customer_id,
            ),
        )
        db.commit()
        save_tags(customer_id, request.form.get("tags", ""))
        flash("Kontakt wurde aktualisiert.")
        return redirect(url_for("customer_detail", customer_id=customer_id))

    customer = db.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer:
        flash("Kontakt nicht gefunden.")
        return redirect(url_for("index"))
    ensure_customer_bonus_card(db, customer_id)
    db.commit()
    customer = db.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()

    appt_limit = 40 if is_admin_world_session() else 8
    appointments = db.execute(
        "SELECT * FROM appointments WHERE customer_id = ? ORDER BY appointment_at DESC LIMIT ?",
        (customer_id, appt_limit),
    ).fetchall()
    logs = db.execute(
        "SELECT * FROM email_log WHERE customer_id = ? ORDER BY sent_at DESC LIMIT 25",
        (customer_id,),
    ).fetchall()
    tags_text = ", ".join(
        r["tag"] for r in db.execute("SELECT tag FROM customer_tags WHERE customer_id = ? ORDER BY tag", (customer_id,)).fetchall()
    )
    next_appt = customer_next_appointment(db, customer_id)
    management = customer_management_context(customer, db=db) if is_admin_world_session() else None

    return render_template(
        "admin_customer_detail.html" if is_admin_world_session() else "staff_customer_detail.html",
        customer=customer,
        appointments=appointments,
        logs=logs,
        tags_text=tags_text,
        wa_link=whatsapp_link(customer),
        wa_comeback_link=whatsapp_link(customer, comeback_whatsapp_text(customer)),
        wa_next_appt_link=whatsapp_link(customer, appointment_whatsapp_text(customer, next_appt)) if next_appt else "",
        wa_birthday_link=whatsapp_link(customer, communication_template_text("birthday_message", customer=customer)),
        wa_review_link=whatsapp_link(customer, communication_template_text("review_request", customer=customer)),
        customer_status=customer_activity_status(appointments[0]["appointment_at"]) if appointments else "neu",
        bonus_card=bonus_card_detail_context(db, customer),
        next_appointment=internal_appointment_context(next_appt),
        current_endpoint="customer_detail",
        app_version=APP_VERSION,
        simple_staff_members=staff_members_for_simple_mode(db),
        customer_management=management,
    )


@app.route("/customer/<int:customer_id>/bonus/stamp", methods=["POST"])
@login_required
def customer_bonus_stamp(customer_id):
    db = get_db()
    customer = db.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer:
        flash("Kontakt nicht gefunden.")
        return redirect(url_for("customer_search_page"))
    success, message = confirm_bonus_visit(db, customer, stamped_by=bonus_actor_name())
    db.commit()
    flash(message)
    return redirect(url_for("customer_detail", customer_id=customer_id))


@app.route("/customer/<int:customer_id>/bonus/correct", methods=["POST"])
@login_required
def customer_bonus_correct(customer_id):
    db = get_db()
    customer = db.execute("SELECT _id FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer:
        flash("Kontakt nicht gefunden.")
        return redirect(url_for("customer_search_page"))
    correct_bonus_visit(db, customer_id, stamped_by=bonus_actor_name())
    db.commit()
    flash("Korrektur -1 wurde gespeichert.")
    return redirect(url_for("customer_detail", customer_id=customer_id))


@app.route("/customer/<int:customer_id>/bonus/redeem", methods=["POST"])
@login_required
def customer_bonus_redeem(customer_id):
    db = get_db()
    customer = db.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer:
        flash("Kontakt nicht gefunden.")
        return redirect(url_for("customer_search_page"))
    try:
        visits = int(_row_value(customer, "bonus_visits", default=0) or 0)
    except (TypeError, ValueError):
        visits = 0
    if visits >= BONUS_CARD_TARGET_VISITS:
        if redeem_bonus_reward(db, customer_id):
            db.commit()
            flash("10 \u20ac Gutschrift wurde eingel\u00f6st. Die Bonuscard startet wieder bei 0 von 12.")
        else:
            db.rollback()
            flash("Die Gutschrift wurde nicht ver\u00e4ndert. Bitte den Bonusstand erneut pr\u00fcfen.")
    else:
        flash("10 \u20ac Bonus verf\u00fcgbar")
    return redirect(url_for("customer_detail", customer_id=customer_id))


@app.route("/api/customer/<int:customer_id>/summary")
@login_required
def customer_summary_api(customer_id):
    db = get_db()
    customer = db.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer:
        return jsonify({"ok": False, "error": "Kontakt nicht gefunden."}), 404

    latest_appointment = db.execute(
        "SELECT appointment_at, title, staff_name, status FROM appointments WHERE customer_id = ? ORDER BY appointment_at DESC LIMIT 1",
        (customer_id,),
    ).fetchone()
    tags = [
        r["tag"]
        for r in db.execute("SELECT tag FROM customer_tags WHERE customer_id = ? ORDER BY tag", (customer_id,)).fetchall()
    ]
    return jsonify({
        "ok": True,
        "item": {
            "id": customer["_id"],
            "name": customer_full_name(customer),
            "email": customer["_mail"] or "",
            "phone": customer_phone(customer),
            "city": customer["Customer_Stadt"] or "",
            "address": customer["Customer_Adresse"] or "",
            "zip": customer["Customer_Postleitzahl"] or "",
            "notes": customer["_notes"] or "",
            "birthdate": customer["_birthdate"] or "",
            "tags": tags,
            "latest_appointment": dict(latest_appointment) if latest_appointment else None,
            "detail_url": url_for("customer_detail", customer_id=customer_id),
            "call_url": normalized_phone_number(customer_phone(customer)) and f"tel:{normalized_phone_number(customer_phone(customer))}" or "",
        }
    })


def save_tags(customer_id, tags_text):
    tags = sorted({t.strip() for t in tags_text.split(",") if t.strip()})
    db = get_db()
    db.execute("DELETE FROM customer_tags WHERE customer_id = ?", (customer_id,))
    for tag in tags:
        db.execute(
            "INSERT OR IGNORE INTO customer_tags(customer_id, tag, created_at) VALUES (?, ?, ?)",
            (customer_id, tag, datetime.now().isoformat(timespec="seconds")),
        )
    db.commit()


@app.route("/appointment/new/<int:customer_id>", methods=["POST"])
@login_required
def appointment_new(customer_id):
    db = get_db()
    payload = appointment_payload_from_form(request.form, db=db)
    appointment_at = (request.form.get("appointment_at") or "").strip()
    actor_name = _normalize_staff_name(request.form.get("actor_name") or payload["staff_name"], default=payload["staff_name"], db=db)
    if not appointment_at or not _parse_dt_safe(appointment_at):
        flash("Bitte ein gültiges Datum und eine Uhrzeit für den Termin angeben.")
        return redirect(url_for("customer_detail", customer_id=customer_id))
    customer_row = db.execute("SELECT _id FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer_row:
        flash("Der ausgewählte Kontakt wurde nicht gefunden.")
        return redirect(url_for("customer_search_page"))
    if appointment_duplicate_exists(customer_id, appointment_at, payload["title"], payload["staff_name"], db=db):
        flash("Dieser Termin wurde bereits gespeichert.")
        return redirect(url_for("customer_detail", customer_id=customer_id))
    db.execute(
        """
        INSERT INTO appointments(customer_id, title, appointment_at, notes, reminder_hours, created_at, status, staff_name, created_by, updated_at, service_codes, service_summary, duration_minutes, processing_minutes, source)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            customer_id,
            payload["title"],
            appointment_at,
            payload["notes"],
            payload["reminder_hours"],
            datetime.now().isoformat(timespec="seconds"),
            payload["status"],
            payload["staff_name"],
            actor_name,
            datetime.now().isoformat(timespec="seconds"),
            payload["service_codes"],
            payload["service_summary"],
            payload["duration_minutes"],
            payload["processing_minutes"],
            "customer_profile",
        ),
    )
    db.commit()
    flash_msg = "Termin wurde gespeichert."
    flash(flash_msg)
    return redirect(url_for("customer_detail", customer_id=customer_id))


@app.route("/appointment/edit/<int:appointment_id>", methods=["POST"])
@login_required
def appointment_edit(appointment_id):
    db = get_db()
    row = db.execute("SELECT customer_id FROM appointments WHERE id = ?", (appointment_id,)).fetchone()
    if not row:
        flash("Termin nicht gefunden.")
        return redirect(url_for("index"))

    appointment_at = request.form.get("appointment_at", "").strip()
    if not appointment_at or not _parse_dt_safe(appointment_at):
        flash("Bitte ein gültiges Datum und eine Uhrzeit für den Termin angeben.")
        return redirect(url_for("customer_detail", customer_id=row["customer_id"]))

    payload = appointment_payload_from_form(request.form, db=db)
    if appointment_conflict_exists(appointment_id, appointment_at, payload["staff_name"], customer_id=row["customer_id"], db=db):
        flash("Fuer diese Kundin gibt es bereits einen Termin zur gleichen Zeit.")
        return redirect(url_for("customer_detail", customer_id=row["customer_id"]))
    db.execute(
        """
        UPDATE appointments
        SET title = ?, appointment_at = ?, notes = ?, reminder_hours = ?, status = ?, staff_name = ?, updated_at = ?, service_codes = ?, service_summary = ?, duration_minutes = ?, processing_minutes = ?
        WHERE id = ?
        """,
        (
            payload["title"],
            appointment_at,
            payload["notes"],
            payload["reminder_hours"],
            payload["status"],
            payload["staff_name"],
            datetime.now().isoformat(timespec="seconds"),
            payload["service_codes"],
            payload["service_summary"],
            payload["duration_minutes"],
            payload["processing_minutes"],
            appointment_id,
        ),
    )
    db.commit()
    flash("Termin wurde aktualisiert.")
    return redirect(url_for("customer_detail", customer_id=row["customer_id"]))



@app.route("/appointment/delete/<int:appointment_id>", methods=["POST"])
@login_required
def appointment_delete(appointment_id):
    db = get_db()
    row = db.execute("SELECT customer_id FROM appointments WHERE id = ?", (appointment_id,)).fetchone()
    if row:
        db.execute("DELETE FROM appointments WHERE id = ?", (appointment_id,))
        db.commit()
        flash("Termin wurde gelöscht.")
        return redirect(url_for("customer_detail", customer_id=row["customer_id"]))
    flash("Termin nicht gefunden.")
    return redirect(url_for("index"))


@app.route("/appointment/status/<int:appointment_id>", methods=["POST"])
@login_required
def appointment_update_status(appointment_id):
    db = get_db()
    allowed_status = {"geplant", "erledigt", "abgesagt", "verschoben", "no_show"}
    status = (request.form.get("status") or "geplant").strip()
    if status not in allowed_status:
        status = "geplant"
    row = db.execute("SELECT customer_id FROM appointments WHERE id = ?", (appointment_id,)).fetchone()
    if not row:
        flash("Termin nicht gefunden.")
        return redirect(url_for("index"))
    db.execute("UPDATE appointments SET status = ? WHERE id = ?", (status, appointment_id))
    db.commit()
    flash("Terminstatus wurde aktualisiert.")
    return redirect(url_for("customer_detail", customer_id=row["customer_id"]))


@app.route("/staff/appointment/<int:appointment_id>/edit", methods=["GET", "POST"])
@staff_or_admin_required
def staff_appointment_edit(appointment_id):
    set_ui_world("staff")
    db = get_db()
    row = db.execute(
        """
        SELECT a.*, c._id AS customer_id_ref,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname, '') AS customer_firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name, '') AS customer_lastname
        FROM appointments a
        LEFT JOIN _Customers c ON c._id = a.customer_id
        WHERE a.id = ?
        LIMIT 1
        """,
        (appointment_id,),
    ).fetchone()
    if not row:
        flash("Termin wurde nicht gefunden.")
        return redirect(url_for("staff_today"))

    requested_staff = (request.args.get("staff") or "").strip()
    requested_date = (request.args.get("date") or "").strip()
    requested_mine = (request.args.get("mine") or "").strip()
    active_staff = get_staff_options(db)
    redirect_staff = requested_staff if requested_staff in {"Alle", *active_staff} else ((row["staff_name"] or "").strip() if (row["staff_name"] or "").strip() in active_staff else "Alle")
    redirect_date = requested_date or str(row["appointment_at"] or "")[:10] or datetime.now().date().isoformat()
    redirect_mine = 1 if requested_mine.lower() in {"1", "true", "yes", "on"} else (0 if is_admin_world_session() or redirect_staff == "Alle" else 1)

    if request.method == "POST":
        appointment_at = (request.form.get("appointment_at") or "").strip()
        if not appointment_at or not _parse_dt_safe(appointment_at):
            flash("Bitte ein gültiges Datum und eine Uhrzeit auswählen.")
            return redirect(url_for("staff_appointment_edit", appointment_id=appointment_id, date=redirect_date, staff=redirect_staff, mine=redirect_mine))

        allowed_status = {"geplant", "erledigt", "abgesagt", "verschoben", "no_show"}
        next_status = (request.form.get("status") or "geplant").strip()
        if next_status not in allowed_status:
            next_status = "geplant"

        selected_ids = [part.strip() for part in request.form.getlist("selected_services") if part.strip()]
        if not selected_ids:
            selected_ids = [part.strip() for part in (request.form.get("selected_services") or "").split(",") if part.strip()]
        selected_services = [SERVICE_PRESET_MAP[item] for item in selected_ids if item in SERVICE_PRESET_MAP]
        service_summary = ", ".join(item["label"] for item in selected_services)
        duration_minutes = sum(int(item.get("active", 0) or 0) for item in selected_services) or 30
        processing_minutes = sum(int(item.get("processing", 0) or 0) for item in selected_services)
        service_codes = ",".join(item["id"] for item in selected_services)
        staff_name = _normalize_staff_name(
            request.form.get("staff_name"),
            default=default_staff_for_simple_mode(db),
            db=db,
        )
        if appointment_conflict_exists(appointment_id, appointment_at, staff_name, customer_id=row["customer_id"], db=db):
            flash("Fuer diese Kundin gibt es bereits einen Termin zur gleichen Zeit.")
            return redirect(url_for("staff_appointment_edit", appointment_id=appointment_id, date=redirect_date, staff=redirect_staff, mine=redirect_mine))

        db.execute(
            """
            UPDATE appointments
            SET appointment_at = ?, staff_name = ?, status = ?, notes = ?, service_codes = ?, service_summary = ?, duration_minutes = ?, processing_minutes = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                appointment_at,
                staff_name,
                next_status,
                (request.form.get("notes") or "").strip(),
                service_codes,
                service_summary,
                duration_minutes,
                processing_minutes,
                datetime.now().isoformat(timespec="seconds"),
                appointment_id,
            ),
        )
        db.commit()
        flash("Termin wurde aktualisiert.")
        next_staff = redirect_staff if redirect_staff == "Alle" else staff_name
        next_mine = redirect_mine if next_staff != "Alle" else 0
        return redirect(calendar_day_redirect_for(appointment_at[:10], next_staff, mine=next_mine))

    return render_template(
        "staff_appointment_edit.html",
        appt=row,
        service_presets=SERVICE_PRESETS,
        simple_staff_members=staff_members_for_simple_mode(db),
        return_url=calendar_day_redirect_for(redirect_date, redirect_staff, mine=redirect_mine),
        delete_action=url_for("staff_appointment_delete", appointment_id=appointment_id, date=redirect_date, staff=redirect_staff, mine=redirect_mine),
        current_endpoint="staff_appointment_edit",
        app_version=APP_VERSION,
    )


@app.route("/staff/appointment/<int:appointment_id>/delete", methods=["POST"])
@staff_or_admin_required
def staff_appointment_delete(appointment_id):
    set_ui_world("staff")
    db = get_db()
    row = db.execute(
        "SELECT id, customer_id, appointment_at, staff_name, title, service_summary, manual_firstname, manual_lastname FROM appointments WHERE id = ? LIMIT 1",
        (appointment_id,),
    ).fetchone()
    if not row:
        flash("Termin wurde nicht gefunden.")
        return redirect(url_for("staff_today"))

    requested_date = (request.form.get("date") or request.args.get("date") or "").strip()
    requested_staff = (request.form.get("staff") or request.args.get("staff") or "").strip()
    requested_mine = (request.form.get("mine") or request.args.get("mine") or "").strip()
    if (request.form.get("confirm_delete") or "").strip().lower() != "yes":
        flash("Loeschen wurde nicht bestaetigt.")
        return redirect(url_for("staff_appointment_edit", appointment_id=appointment_id, date=requested_date, staff=requested_staff, mine=requested_mine))

    db.execute("DELETE FROM appointments WHERE id = ?", (appointment_id,))
    db.commit()
    flash("Termin wurde geloescht.")
    return redirect(
        appointment_delete_redirect_target(
            row,
            fallback_date=requested_date,
            fallback_staff=requested_staff,
            fallback_mine=1 if requested_mine.lower() in {"1", "true", "yes", "on"} else 0,
        )
    )





GERMAN_WEEKDAYS = [
    "Montag",
    "Dienstag",
    "Mittwoch",
    "Donnerstag",
    "Freitag",
    "Samstag",
    "Sonntag",
]

GERMAN_MONTHS = [
    "Januar",
    "Februar",
    "März",
    "April",
    "Mai",
    "Juni",
    "Juli",
    "August",
    "September",
    "Oktober",
    "November",
    "Dezember",
]


def weekday_name_de(date_obj):
    return GERMAN_WEEKDAYS[date_obj.weekday()]


def month_name_de(month_number):
    return GERMAN_MONTHS[month_number - 1]


def format_date_de(date_obj):
    return date_obj.strftime("%d.%m.%Y")


def format_date_short_de(date_obj):
    return date_obj.strftime("%d.%m.")


def format_weekday_short_de(date_obj):
    return weekday_name_de(date_obj)[:2]


def format_day_label_de(date_obj):
    return f"{weekday_name_de(date_obj)}, {format_date_de(date_obj)}"


def format_day_chip_label_de(date_obj):
    return f"{format_weekday_short_de(date_obj)} {format_date_short_de(date_obj)}"


def format_month_label_de(date_obj):
    return f"{month_name_de(date_obj.month)} {date_obj.year}"


def _parse_date(value):
    try:
        return datetime.fromisoformat(str(value)).date()
    except Exception:
        return datetime.now().date()


def parse_iso_date(value):
    return _parse_date(value)


APPOINTMENT_CANCELLED_STATUSES = {
    "abgesagt",
    "storniert",
    "gel\u00f6scht",
    "geloescht",
    "cancelled",
    "canceled",
}


def customer_next_appointment(db, customer_id):
    if not customer_id:
        return None
    now_value = datetime.now().isoformat(timespec="minutes")
    rows = db.execute(
        """
        SELECT *
        FROM appointments
        WHERE customer_id = ?
          AND appointment_at IS NOT NULL
          AND TRIM(appointment_at) <> ''
          AND appointment_at >= ?
        ORDER BY appointment_at ASC
        LIMIT 20
        """,
        (customer_id, now_value),
    ).fetchall()
    for row in rows:
        status = ((row["status"] if "status" in row.keys() else "") or "").strip().lower()
        if status in APPOINTMENT_CANCELLED_STATUSES:
            continue
        return row
    return None


def appointment_service_label(appointment, *, include_notes=False):
    if not appointment:
        return ""
    keys = appointment.keys() if hasattr(appointment, "keys") else []
    service_summary = ((appointment["service_summary"] if "service_summary" in keys else "") or "").strip()
    title = ((appointment["title"] if "title" in keys else "") or "").strip()
    notes = ((appointment["notes"] if include_notes and "notes" in keys else "") or "").strip()
    label = service_summary or (title if title and title != "Salon-Termin" else "")
    if include_notes and notes and notes != label:
        return " - ".join(part for part in [label, notes] if part)
    return label


def public_appointment_context(appointment):
    if not appointment:
        return None
    dt_value = _parse_dt_safe(appointment["appointment_at"])
    if not dt_value:
        return None
    staff_name = ((appointment["staff_name"] if "staff_name" in appointment.keys() else "") or "").strip()
    return {
        "when": f"{weekday_name_de(dt_value.date())}, {dt_value.day}. {month_name_de(dt_value.month)} {dt_value.year} um {dt_value.strftime('%H:%M')} Uhr",
        "staff": staff_display_name(staff_name) if staff_name else "",
        "service": appointment_service_label(appointment, include_notes=False),
    }


def internal_appointment_context(appointment):
    if not appointment:
        return None
    dt_value = _parse_dt_safe(appointment["appointment_at"])
    if not dt_value:
        return None
    staff_name = ((appointment["staff_name"] if "staff_name" in appointment.keys() else "") or "").strip()
    staff_filter = staff_name if staff_name in get_staff_options() else "Alle"
    return {
        "id": appointment["id"],
        "date": dt_value.strftime("%d.%m.%Y"),
        "time": dt_value.strftime("%H:%M"),
        "staff": staff_display_name(staff_name) if staff_name else "nicht festgelegt",
        "service": appointment_service_label(appointment, include_notes=True) or "Termin",
        "calendar_url": url_for("calendar_view", view="day", date=dt_value.date().isoformat(), staff=staff_filter, mine=0 if is_admin_world_session() else 1),
    }


def _calendar_event_dict(appt):
    status = appt["status"] or "geplant"
    try:
        time_short = datetime.fromisoformat(str(appt["appointment_at"])).strftime("%H:%M")
    except Exception:
        time_short = str(appt["appointment_at"])[11:16]
    duration_minutes = int(appt["duration_minutes"] or 30) if "duration_minutes" in appt.keys() else 30
    processing_minutes = int(appt["processing_minutes"] or 0) if "processing_minutes" in appt.keys() else 0
    return {
        "id": appt["id"],
        "customer_id": appt["customer_id"],
        "title": appt["title"],
        "service_codes": (appt["service_codes"] or "") if "service_codes" in appt.keys() else "",
        "service_summary": (appt["service_summary"] or "") if "service_summary" in appt.keys() else "",
        "duration_minutes": duration_minutes,
        "processing_minutes": processing_minutes,
        "appointment_at": appt["appointment_at"],
        "time_short": time_short,
        "status": status,
        "status_class": status.lower().replace(" ", "-"),
        "staff_name": appt["staff_name"] or get_default_staff(),
        "staff_label": staff_display_name(appt["staff_name"], default=get_default_staff()),
        "firstname": appt["_firstname"],
        "lastname": appt["_name"],
        "customer_name": f"{appt['_firstname'] or ''} {appt['_name'] or ''}".strip(),
        "phone": customer_phone(appt) or "-",
        "notes": appt["notes"] or "",
    }



def _fetch_calendar_appointments(start_dt, end_dt, staff="Alle"):
    db = get_db()
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    query = f"""
        SELECT a.*,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name,
               COALESCE(NULLIF(a.manual_phone, ''), {mobile_sql}) AS Customer_Mobiltelefon,
               COALESCE(NULLIF(a.manual_phone, ''), {phone_sql}) AS Customer_PersoenlichesTelefon
        FROM appointments a
        JOIN _Customers c ON c._id = a.customer_id
        WHERE a.appointment_at >= ? AND a.appointment_at < ?
    """
    params = [start_dt.isoformat(timespec="minutes"), end_dt.isoformat(timespec="minutes")]

    if staff and staff != "Alle":
        query += " AND COALESCE(a.staff_name, ?) = ?"
        params.extend([get_default_staff(db), staff])

    query += " ORDER BY a.appointment_at ASC"
    return db.execute(query, tuple(params)).fetchall()


def _build_day_view(selected_date, staff="Alle"):
    start_dt = datetime.combine(selected_date, datetime.min.time())
    end_dt = start_dt + timedelta(days=1)
    rows = _fetch_calendar_appointments(start_dt, end_dt, staff)
    return {
        "selected_date": selected_date.isoformat(),
        "items": [_calendar_event_dict(r) for r in rows],
        "label": format_day_label_de(selected_date),
        "timeline": build_day_timeline(selected_date, staff),
    }


def _build_week_view(selected_date, staff="Alle"):
    monday = selected_date - timedelta(days=selected_date.weekday())
    sunday = monday + timedelta(days=6)
    start_dt = datetime.combine(monday, datetime.min.time())
    end_dt = datetime.combine(sunday + timedelta(days=1), datetime.min.time())
    rows = _fetch_calendar_appointments(start_dt, end_dt, staff)

    by_day = {(monday + timedelta(days=i)).isoformat(): [] for i in range(7)}
    for row in rows:
        day_key = str(row["appointment_at"])[:10]
        by_day.setdefault(day_key, []).append(_calendar_event_dict(row))

    days = []
    for i in range(7):
        current = monday + timedelta(days=i)
        days.append({
            "date": current.isoformat(),
            "name": weekday_name_de(current),
            "label": format_date_short_de(current),
            "items": by_day.get(current.isoformat(), []),
            "is_today": current == datetime.now().date(),
        })
    return {
        "selected_date": selected_date.isoformat(),
        "monday": monday.isoformat(),
        "sunday": sunday.isoformat(),
        "days": days,
        "label": f"{monday.strftime('%d.%m.%Y')} – {sunday.strftime('%d.%m.%Y')}",
    }


def _build_month_view(selected_date, staff="Alle"):
    first_day = selected_date.replace(day=1)
    start_weekday = first_day.weekday()
    start_cell = first_day - timedelta(days=start_weekday)
    end_cell = start_cell + timedelta(days=42)

    rows = _fetch_calendar_appointments(
        datetime.combine(start_cell, datetime.min.time()),
        datetime.combine(end_cell, datetime.min.time()),
        staff,
    )
    by_day = {}
    for row in rows:
        day_key = str(row["appointment_at"])[:10]
        by_day.setdefault(day_key, []).append(_calendar_event_dict(row))

    cells = []
    for i in range(42):
        current = start_cell + timedelta(days=i)
        cells.append({
            "date": current.isoformat(),
            "date_label": format_day_label_de(current),
            "day": current.day,
            "items": by_day.get(current.isoformat(), []),
            "in_month": current.month == first_day.month,
            "is_today": current == datetime.now().date(),
        })

    weeks = [cells[i:i+7] for i in range(0, 42, 7)]
    return {
        "selected_date": selected_date.isoformat(),
        "month_label": format_month_label_de(first_day),
        "weeks": weeks,
        "weekday_headers": ["Montag", "Dienstag", "Mittwoch", "Donnerstag", "Freitag", "Samstag", "Sonntag"],
    }


def _calendar_nav_date(selected_date, view, step):
    if view == "day":
        return (selected_date + timedelta(days=step)).isoformat()
    if view == "week":
        return (selected_date + timedelta(days=7 * step)).isoformat()

    month = selected_date.month - 1 + step
    year = selected_date.year + month // 12
    month = month % 12 + 1
    day = min(selected_date.day, pycalendar.monthrange(year, month)[1])
    return selected_date.replace(year=year, month=month, day=day).isoformat()


@app.route("/appointments", methods=["GET", "POST"])
@login_required
def appointments_hub():
    db = get_db()

    if request.method == "GET" and not (request.args.get("customer_id") or "").strip().isdigit():
        # Legacy query-string variants now resolve into the canonical
        # calendar flow instead of rendering legacy appointment templates.
        at_raw = (request.args.get("appointment_at") or "").strip()
        parsed = _parse_dt_safe(at_raw)
        day = parsed.date().isoformat() if parsed else parse_iso_date(request.args.get("date")).isoformat()
        staff = (request.args.get("staff") or ("Alle" if is_admin_world_session() else default_staff_for_simple_mode(db))).strip()
        if staff not in {"Alle", *get_staff_options(db)}:
            staff = "Alle" if is_admin_world_session() else default_staff_for_simple_mode(db)
        return redirect(url_for("calendar_view", view="day", date=day, staff=staff, mine=0 if is_admin_world_session() else 1))

    if request.method == "POST":
        customer_id_raw = (request.form.get("customer_id") or "").strip()
        appointment_at = (request.form.get("appointment_at") or "").strip()
        payload = appointment_payload_from_form(request.form, db=db)
        actor_name = _normalize_staff_name(request.form.get("actor_name") or payload["staff_name"], default=payload["staff_name"], db=db)
        manual_firstname = (request.form.get("manual_firstname") or "").strip()
        manual_lastname = (request.form.get("manual_lastname") or "").strip()
        manual_phone = (request.form.get("manual_phone") or "").strip()
        manual_email = (request.form.get("manual_email") or "").strip()
        manual_name = " ".join(part for part in [manual_firstname, manual_lastname] if part).strip()
        manual_placeholder_customer_id = None

        if not appointment_at:
            flash("Bitte Datum und Uhrzeit für den Termin angeben.")
            return redirect(url_for("appointments_hub"))
        if not _parse_dt_safe(appointment_at):
            flash("Das Termin-Datum ist ungültig. Bitte Datum und Uhrzeit neu wählen.")
            return redirect(url_for("appointments_hub"))

        customer_id = None
        notify_customer_id = None
        if customer_id_raw.isdigit():
            customer_id = int(customer_id_raw)
            notify_customer_id = customer_id
            customer_row = db.execute("SELECT _id FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
            if not customer_row:
                flash("Der ausgewählte Kontakt wurde nicht gefunden.")
                return redirect(url_for("appointments_hub"))
        else:
            if not (manual_firstname or manual_lastname):
                flash("Bitte einen Kontakt aus der Datenbank wählen oder einen Namen für den manuellen Termin eintragen.")
                return redirect(url_for("appointments_hub"))
            manual_placeholder_customer_id = ensure_manual_placeholder_customer(db)
            customer_id = manual_placeholder_customer_id

        if appointment_duplicate_exists(
            customer_id,
            appointment_at,
            payload["title"],
            payload["staff_name"],
            manual_firstname=manual_firstname,
            manual_lastname=manual_lastname,
            manual_phone=manual_phone,
            db=db,
        ):
            flash("Dieser Termin wurde bereits gespeichert.")
            return redirect(url_for("appointments_hub"))

        db.execute(
            """
            INSERT INTO appointments(customer_id, title, appointment_at, notes, reminder_hours, created_at, status, staff_name, created_by, updated_at, manual_firstname, manual_lastname, manual_phone, manual_email, service_codes, service_summary, duration_minutes, processing_minutes, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                customer_id,
                payload["title"],
                appointment_at,
                payload["notes"],
                payload["reminder_hours"],
                datetime.now().isoformat(timespec="seconds"),
                payload["status"],
                payload["staff_name"],
                actor_name,
                datetime.now().isoformat(timespec="seconds"),
                manual_firstname,
                manual_lastname,
                manual_phone,
                manual_email,
                payload["service_codes"],
                payload["service_summary"],
                payload["duration_minutes"],
                payload["processing_minutes"],
                (request.form.get("source") or "").strip(),
            ),
        )
        db.commit()
        flash_msg = "Termin wurde gespeichert."
        if not customer_id_raw.isdigit() and (manual_firstname or manual_lastname):
            flash_msg += " Manueller Kontakt wurde nicht in der Kundenliste gespeichert."
        flash(flash_msg)
        if is_admin_world_session():
            return redirect(url_for("appointments_hub"))
        return redirect(calendar_day_redirect_for(appointment_at[:10], payload["staff_name"], mine=1))

    email_sql, mobile_sql, phone_sql, _ = customer_contact_select_sql()
    if is_admin_world_session():
        customers = db.execute(
            f"""
            SELECT _id, COALESCE(_firstname, '') AS firstname, COALESCE(_name, '') AS lastname,
                   COALESCE({mobile_sql}, {phone_sql}, '') AS phone
            FROM _Customers
            WHERE COALESCE(_name, '') <> '__MANUELLER_TERMIN__'
            ORDER BY COALESCE(_name, '') COLLATE NOCASE ASC, COALESCE(_firstname, '') COLLATE NOCASE ASC
            LIMIT 300
            """
        ).fetchall()
    else:
        customers = []
    today_rows = today_appointments(limit=50)
    active_staff = get_staff_members(db)
    simple_staff_members = staff_members_for_simple_mode(db)
    default_staff = get_default_staff(db)
    today_split = {name: [] for name in active_staff}
    for row in today_rows:
        staff_name = row["staff_name"] if row["staff_name"] in active_staff else default_staff
        today_split.setdefault(staff_name, []).append(row)

    prefill_at = (request.args.get("appointment_at") or "").strip()
    if not prefill_at:
        prefill_at = datetime.now().replace(second=0, microsecond=0).isoformat(timespec="minutes")
    prefill_staff = _normalize_staff_name(request.args.get("staff"), default=get_default_staff(db), db=db)
    if prefill_staff == "Alle":
        prefill_staff = DEFAULT_STAFF
    prefill_source = (request.args.get("source") or "manual").strip()
    prefill_payload = {
        "customer_id": (request.args.get("customer_id") or "").strip(),
        "customer_name": "",
        "selected_services": "",
        "service_summary": "",
        "appointment_at": prefill_at,
        "active_until": "",
        "finish_at": "",
        "staff_name": default_staff_for_simple_mode(db) if not is_admin_session() else prefill_staff,
        "status": "geplant",
        "reminder_hours": 24,
        "notes": "",
        "manual_firstname": "",
        "manual_lastname": "",
        "manual_phone": "",
        "manual_email": "",
        "duration_minutes": 30,
        "processing_minutes": 0,
    }
    if prefill_payload["customer_id"].isdigit():
        prefill_customer = db.execute(
            "SELECT _firstname, _name FROM _Customers WHERE _id = ? LIMIT 1",
            (int(prefill_payload["customer_id"]),),
        ).fetchone()
        if prefill_customer:
            prefill_payload["customer_name"] = customer_full_name(prefill_customer)
            prefill_source = "customer_profile" if prefill_source == "manual" else prefill_source
    ping_token = (request.args.get("ping") or "").strip()
    if ping_token:
        ping = get_appointment_ping(ping_token, mark_used=True, db=db)
        if ping:
            prefill_payload.update(ping["payload"])
            prefill_at = prefill_payload["appointment_at"] or prefill_at
            prefill_staff = prefill_payload["staff_name"] or prefill_staff
            prefill_source = "qr_ping"
        else:
            flash("QR-Ping nicht gefunden oder abgelaufen.")

    template_name = "admin_appointments.html" if is_admin_world_session() else "staff_new_appointment.html"
    return render_template(
        template_name,
        customers=customers,
        today_split=today_split,
        upcoming=next_appointments(limit=20),
        current_endpoint="appointments_hub",
        app_version=APP_VERSION,
        prefill_at=prefill_at,
        prefill_staff=prefill_staff,
        prefill_source=prefill_source,
        prefill_payload=prefill_payload,
        service_presets=SERVICE_PRESETS,
        simple_staff_members=simple_staff_members,
    )


@app.route("/appointments/ping/<token>")
@login_required
def appointment_ping_open(token):
    return redirect(url_for("appointments_hub", ping=(token or "").strip(), source="qr_ping"))


@app.route("/api/appointments/ping", methods=["POST"])
@login_required
def appointment_ping_create():
    db = get_db()
    payload = request.get_json(silent=True) or {}
    created_by = session.get("staff_name") or session.get("admin_username") or ""
    ping = create_appointment_ping(payload, created_by=created_by, db=db)
    db.commit()
    link_url = url_for("appointment_ping_open", token=ping["token"], _external=True)
    qr_url = f"https://api.qrserver.com/v1/create-qr-code/?size=320x320&data={quote(link_url, safe='')}"
    return jsonify(
        {
            "ok": True,
            "token": ping["token"],
            "url": link_url,
            "qr_url": qr_url,
            "expires_at": ping["expires_at"],
            "payload": ping["payload"],
        }
    )



@app.route("/calendar")
@login_required
def calendar_view():
    db = get_db()
    is_admin_world = is_admin_world_session()
    selected_date = parse_iso_date(request.args.get("date"))
    calendar_mode = (request.args.get("mode") or "view").strip().lower()
    if calendar_mode not in {"view", "book"}:
        calendar_mode = "view"
    view = (request.args.get("view") or "month").strip().lower()
    if view not in {"month", "day"}:
        view = "month"

    own_staff = default_staff_for_simple_mode(db)
    staff_raw = (request.args.get("staff") or ("Alle" if is_admin_world else own_staff)).strip()
    mine_mode = (request.args.get("mine") or "").strip().lower() in {"1", "true", "yes", "on"}
    if not is_admin_world and (mine_mode or not staff_raw):
        staff_raw = own_staff
    if staff_raw == "Sven" and not is_admin_world:
        staff_raw = own_staff
    active_booking_staff = staff_members_for_simple_mode(db)
    if staff_raw not in ["Alle", *active_booking_staff]:
        staff_raw = "Alle" if is_admin_world else own_staff

    month_anchor = selected_date.replace(day=1)
    prev_month = (month_anchor - timedelta(days=1)).replace(day=1)
    next_month = (month_anchor + timedelta(days=32)).replace(day=1)

    # Monatliche Marker zeigen nur aktive Mitarbeiterinnen. Historische Termine
    # bleiben im Tagesbereich erhalten, erzeugen aber keine aktive Team-Spalte.
    month_start = month_anchor
    month_end = (month_anchor + timedelta(days=32)).replace(day=1)
    month_rows = db.execute(
        """
        SELECT substr(appointment_at, 1, 10) AS day_key,
               COALESCE(staff_name, ?) AS staff_name,
               COUNT(*) AS cnt
        FROM appointments
        WHERE appointment_at >= ? AND appointment_at < ?
        GROUP BY substr(appointment_at, 1, 10), COALESCE(staff_name, ?)
        """,
        (get_default_staff(db), month_start.isoformat(), month_end.isoformat(), get_default_staff(db)),
    ).fetchall()
    month_markers = {}
    for row in month_rows:
        day_key = (row["day_key"] or "").strip()
        if not day_key:
            continue
        month_markers.setdefault(day_key, {"total": 0, "active": 0})
        count = int(row["cnt"] or 0)
        month_markers[day_key]["total"] += count
        staff_key = (row["staff_name"] or "").strip().lower()
        if staff_key in {name.lower() for name in active_booking_staff}:
            month_markers[day_key]["active"] += count

    # Monatsraster (Mo-So, 6 Wochen).
    start_cell = month_anchor - timedelta(days=month_anchor.weekday())
    cells = []
    for i in range(42):
        cell_date = start_cell + timedelta(days=i)
        key = cell_date.isoformat()
        marker = month_markers.get(key, {"total": 0, "active": 0})
        cells.append(
            {
                "date": key,
                "day": cell_date.day,
                "in_month": cell_date.month == month_anchor.month,
                "is_today": cell_date == datetime.now().date(),
                "count_total": marker["total"],
                "count_active": marker["active"],
            }
        )
    month_weeks = [cells[i:i + 7] for i in range(0, 42, 7)]

    # Tagesansicht mit aktiven Team-Spalten und einer neutralen Alttermin-Spalte.
    day_items_all = appointments_for_day(selected_date, "Alle", limit=180, db=db)
    day_by_staff = {member: [] for member in active_booking_staff}
    day_legacy = []
    col_general = []
    for item in day_items_all:
        staff_name = (item.get("staff_name") or "").strip()
        if staff_name in day_by_staff:
            day_by_staff[staff_name].append(item)
        elif staff_name in RETIRED_STAFF_NAMES:
            day_legacy.append(item)
        else:
            col_general.append(item)
    if staff_raw in day_by_staff:
        visible_columns = [staff_raw]
    else:
        visible_columns = list(day_by_staff)
        if day_legacy:
            visible_columns.append("Bestehende Termine")
        if col_general:
            visible_columns.append("Allgemein")

    hours = opening_hours_for_date(selected_date)
    opening_label = (f"Geöffnet: {hours[0]}–{hours[1]} Uhr" if hours else "Heute geschlossen")
    time_slots = []
    if hours:
        try:
            start_h, start_m = [int(x) for x in str(hours[0]).split(":")]
            end_h, end_m = [int(x) for x in str(hours[1]).split(":")]
            cursor = datetime.combine(selected_date, datetime.min.time()).replace(hour=start_h, minute=start_m)
            end_at = datetime.combine(selected_date, datetime.min.time()).replace(hour=end_h, minute=end_m)
            while cursor < end_at:
                time_slots.append(cursor.strftime("%H:%M"))
                cursor += timedelta(minutes=30)
        except Exception:
            time_slots = []

    return render_template(
        "calendar_compact.html",
        current_endpoint="calendar_view",
        app_version=APP_VERSION,
        is_admin_world=is_admin_world,
        view=view,
        selected_date=selected_date.isoformat(),
        selected_date_label=format_day_label_de(selected_date),
        month_label=format_month_label_de(month_anchor),
        month_prev=prev_month.isoformat(),
        month_next=next_month.isoformat(),
        today_date=datetime.now().date().isoformat(),
        month_weeks=month_weeks,
        calendar_mode=calendar_mode,
        staff_filter=staff_raw,
        visible_columns=visible_columns,
        own_staff=own_staff,
        opening_label=opening_label,
        active_booking_staff=active_booking_staff,
        day_by_staff=day_by_staff,
        day_legacy=day_legacy,
        time_slots=time_slots,
        service_presets=SERVICE_PRESETS,
        free_slots_by_staff={name: quick_free_slots_for_staff(selected_date, name) for name in active_booking_staff},
        day_general=col_general,
    )


@app.route("/api/appointments/feed")
@login_required
def appointments_feed():
    since = (request.args.get("since") or "").strip()
    db = get_db()

    query = """
        SELECT a.id, a.title, a.appointment_at, a.created_at, a.updated_at, a.staff_name, a.status,
               COALESCE(NULLIF(a.created_by, ''), COALESCE(a.staff_name, ?)) AS created_by,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name
        FROM appointments a
        JOIN _Customers c ON c._id = a.customer_id
    """
    params = [get_default_staff(db)]
    if since:
        query += " WHERE COALESCE(a.updated_at, a.created_at) > ?"
        params.append(since)
    query += " ORDER BY COALESCE(a.updated_at, a.created_at) ASC LIMIT 25"

    rows = db.execute(query, tuple(params)).fetchall()
    items = []
    for row in rows:
        customer_name = f"{row['_firstname'] or ''} {row['_name'] or ''}".strip() or "Kundin"
        try:
            appointment_label = datetime.fromisoformat(str(row["appointment_at"])).strftime("%d.%m.%Y um %H:%M")
        except Exception:
            appointment_label = str(row["appointment_at"])
        items.append({
            "id": row["id"],
            "title": row["title"],
            "appointment_at": row["appointment_at"],
            "appointment_label": appointment_label,
            "customer_name": customer_name,
            "staff_name": row["staff_name"] or DEFAULT_STAFF,
            "status": row["status"] or "geplant",
            "created_at": row["created_at"] or "",
            "updated_at": row["updated_at"] or row["created_at"] or "",
            "created_by": staff_display_name(row["created_by"], default=DEFAULT_STAFF),
        })

    return {"ok": True, "items": items, "server_time": datetime.now().isoformat(timespec="seconds")}


@app.route("/api/appointments/today")
@login_required
def api_appointments_today():
    db = get_db()
    day = datetime.now().date().isoformat()
    rows = db.execute(
        """
        SELECT a.id, a.appointment_at, a.title, a.staff_name, a.status,
               COALESCE(NULLIF(a.manual_firstname, ''), c._firstname) AS _firstname,
               COALESCE(NULLIF(a.manual_lastname, ''), c._name) AS _name
        FROM appointments a
        LEFT JOIN _Customers c ON c._id = a.customer_id
        WHERE substr(a.appointment_at, 1, 10) = ?
        ORDER BY a.appointment_at ASC
        LIMIT 200
        """,
        (day,),
    ).fetchall()
    items = []
    for row in rows:
        try:
            label = datetime.fromisoformat(str(row["appointment_at"])).strftime("%H:%M")
        except Exception:
            label = str(row["appointment_at"])
        items.append(
            {
                "id": row["id"],
                "time": label,
                "appointment_at": row["appointment_at"] or "",
                "customer_name": f"{row['_firstname'] or ''} {row['_name'] or ''}".strip() or "Kundin",
                "title": row["title"] or "",
                "staff_name": row["staff_name"] or DEFAULT_STAFF,
                "status": row["status"] or "geplant",
            }
        )
    return json_no_store({"ok": True, "date": day, "count": len(items), "items": items})


@app.route("/api/mail/status")
@login_required
def api_mail_status():
    status = mail_status_summary()
    return {"ok": True, "mail": status}


@app.route("/api/push/public-key")
@login_required
def push_public_key():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/status")
@login_required
def push_status():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/overview")
@admin_required
def push_overview():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/devices")
@admin_required
def push_devices():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/device/<int:subscription_id>/test")
@admin_required
def push_test_device(subscription_id):
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/devices/cleanup", methods=["POST"])
@admin_required
def push_cleanup_devices():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/device/<int:subscription_id>", methods=["DELETE"])
@admin_required
def push_delete_device(subscription_id):
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/subscribe", methods=["POST"])
@login_required
def push_subscribe():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/native-subscribe", methods=["POST"])
@login_required
def push_native_subscribe():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/unsubscribe", methods=["POST"])
@login_required
def push_unsubscribe():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/fcm/register", methods=["POST"])
@login_required
def fcm_register():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/fcm/unregister", methods=["POST"])
@login_required
def fcm_unregister():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/fcm/status")
@admin_required
def fcm_status():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/fcm/test", methods=["POST"])
@admin_required
def fcm_test():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/ping")
@login_required
def push_ping():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/api/push/test", methods=["POST"])
@login_required
def push_test():
    return {"ok": False, "removed": True, "error": "Push-Benachrichtigungen sind nicht Bestandteil dieser App."}, 410
    

@app.route("/push")
@admin_required
def push_center():
    return redirect(url_for("admin_settings"))


@app.route("/staff", methods=["GET", "POST"])
@admin_required
def staff_management():
    db = get_db()
    if request.method == "POST":
        staff_id = (request.form.get("staff_id") or "").strip()
        staff_name = (request.form.get("staff_name") or "").strip()
        display_name = (request.form.get("display_name") or staff_name).strip()
        username = (request.form.get("username") or "").strip().lower()
        password = request.form.get("password", "")
        current_id = int(staff_id) if staff_id.isdigit() else None

        if not staff_name:
            flash("Bitte einen Mitarbeiternamen eintragen.")
        elif staff_name in RETIRED_STAFF_NAMES:
            flash("Dieser Name ist als ehemalige Mitarbeiterin hinterlegt und kann nicht mehr aktiviert werden.")
        elif not username:
            flash("Bitte einen Benutzernamen eintragen.")
        else:
            username_row = db.execute("SELECT id FROM staff_users WHERE username = ? LIMIT 1", (username,)).fetchone()
            staff_row = db.execute("SELECT id FROM staff_users WHERE staff_name = ? LIMIT 1", (staff_name,)).fetchone()
            if username_row and username_row["id"] != current_id:
                flash("Dieser Benutzername ist schon vergeben.")
            elif staff_row and staff_row["id"] != current_id:
                flash("Dieser Mitarbeitername ist schon vergeben.")
            elif current_id:
                sql = "UPDATE staff_users SET username = ?, display_name = ?, staff_name = ?, is_active = 1"
                params = [username, display_name or staff_name, staff_name]
                if password:
                    sql += ", password = ?"
                    params.append(hash_password(password))
                sql += " WHERE id = ?"
                params.append(current_id)
                db.execute(sql, params)
                db.commit()
                flash(f"Mitarbeiter {staff_name} wurde aktualisiert.")
            else:
                db.execute(
                    """
                    INSERT INTO staff_users(username, password, display_name, staff_name, is_active, created_at)
                    VALUES (?, ?, ?, ?, 1, ?)
                    """,
                    (username, hash_password(password) if password else "", display_name or staff_name, staff_name, datetime.now().isoformat(timespec="seconds")),
                )
                db.commit()
                flash(f"Mitarbeiter {staff_name} wurde angelegt.")
        return redirect(url_for("staff_management"))

    staff_users = db.execute(
        """
        SELECT id, username, display_name, staff_name, created_at,
               CASE WHEN COALESCE(password, '') <> '' THEN 1 ELSE 0 END AS has_password
        FROM staff_users
        WHERE COALESCE(is_active, 1) = 1
        ORDER BY created_at ASC, id ASC
        """
    ).fetchall()
    return render_template("staff.html", staff_users=staff_users, current_endpoint="staff_management", app_version=APP_VERSION)


@app.route("/whatsapp")
@login_required
def whatsapp_hub():
    db = get_db()
    q = request.args.get("q", "").strip()
    mobile_sql = customer_mobile_reference("c") or "''"
    phone_sql = customer_personal_phone_reference("c") or "''"
    query = f"""
        SELECT c.*, MAX(a.appointment_at) AS last_appointment_at
        FROM _Customers c
        LEFT JOIN appointments a ON a.customer_id = c._id
    """
    params = []
    conditions = [f"COALESCE({mobile_sql}, {phone_sql}, '') <> ''"]
    if q:
        like = f"%{q}%"
        search_parts = ["c._name LIKE ?", "c._firstname LIKE ?", f"{mobile_sql} LIKE ?"]
        params.extend([like, like, like])
        if phone_sql != "''":
            search_parts.append(f"{phone_sql} LIKE ?")
            params.append(like)
        conditions.append("(" + " OR ".join(search_parts) + ")")
    query += " WHERE " + " AND ".join(conditions)
    query += " GROUP BY c._id ORDER BY c._name, c._firstname LIMIT 200"
    customers = db.execute(query, params).fetchall()

    next_appt_map = {}
    for row in db.execute(
        "SELECT * FROM appointments WHERE appointment_at IS NOT NULL ORDER BY appointment_at ASC"
    ).fetchall():
        cid = row["customer_id"]
        if cid not in next_appt_map:
            next_appt_map[cid] = row
    bot_requests = db.execute(
        """
        SELECT *
        FROM whatsapp_booking_requests
        WHERE status = 'offen'
        ORDER BY created_at ASC
        LIMIT 100
        """
    ).fetchall()

    return render_template(
        "whatsapp.html",
        customers=customers,
        next_appt_map=next_appt_map,
        bot_requests=bot_requests,
        q=q,
        current_endpoint="whatsapp_hub",
        app_version=APP_VERSION,
    )


@app.route("/whatsapp/requests/<int:request_id>/status", methods=["POST"])
@admin_required
def whatsapp_booking_request_status(request_id):
    next_status = (request.form.get("status") or "").strip().lower()
    if next_status not in {"erledigt", "abgelehnt"}:
        flash("Ungültiger Status für die WhatsApp-Anfrage.")
        return redirect(url_for("whatsapp_hub"))
    db = get_db()
    db.execute(
        "UPDATE whatsapp_booking_requests SET status = ?, updated_at = ? WHERE id = ? AND status = 'offen'",
        (next_status, datetime.now().isoformat(timespec="seconds"), request_id),
    )
    db.commit()
    flash("WhatsApp-Terminanfrage wurde aktualisiert.")
    return redirect(url_for("whatsapp_hub"))


@app.route("/api/templates/live")
@admin_required
def templates_live_api():
    db = get_db()
    sync_default_mail_templates(db)
    templates = {
        r["id"]: {"subject": r["subject"], "body": r["body"]}
        for r in db.execute("SELECT * FROM _MailTemplates WHERE id IN ('birthdate','appointment')").fetchall()
    }
    return jsonify(
        {
            "ok": True,
            "templates": templates,
            "message_templates": COMMUNICATION_TEMPLATE_CATALOG,
            "app_version": APP_VERSION,
            "db_path": str(DB_PATH),
        }
    )


@app.route("/templates", methods=["GET", "POST"])
@app.route("/templates/", methods=["GET", "POST"])
@admin_required
def templates_view():
    db = get_db()
    sync_default_mail_templates(db)
    if request.method == "POST":
        for template_id in ["birthdate", "appointment"]:
            subject = request.form.get(f"{template_id}_subject", "").strip()
            body = request.form.get(f"{template_id}_body", "").strip()
            existing = db.execute("SELECT rowid FROM _MailTemplates WHERE id = ? LIMIT 1", (template_id,)).fetchone()
            if existing:
                db.execute("UPDATE _MailTemplates SET subject = ?, body = ? WHERE id = ?", (subject, body, template_id))
            else:
                db.execute("INSERT INTO _MailTemplates(id, subject, body) VALUES (?, ?, ?)", (template_id, subject, body))
        db.commit()
        flash("Vorlagen wurden gespeichert.")
        return redirect(url_for("templates_view"))

    templates = {
        r["id"]: r
        for r in db.execute("SELECT * FROM _MailTemplates WHERE id IN ('birthdate','appointment')").fetchall()
    }
    return render_template(
        "templates.html",
        templates=templates,
        message_templates=COMMUNICATION_TEMPLATE_CATALOG,
        current_endpoint="templates_view",
    )


@app.route("/send-test/<int:customer_id>/<template_id>")
@admin_required
def send_test(customer_id, template_id):
    db = get_db()
    customer = db.execute("SELECT * FROM _Customers WHERE _id = ?", (customer_id,)).fetchone()
    if not customer or not customer["_mail"]:
        flash("Dieser Kontakt hat keine E-Mail-Adresse.")
        return redirect(url_for("customer_detail", customer_id=customer_id))

    appointment = db.execute(
        "SELECT * FROM appointments WHERE customer_id = ? ORDER BY appointment_at ASC LIMIT 1",
        (customer_id,),
    ).fetchone()
    subject, body = render_template_text(template_id, customer, appointment)

    try:
        send_email(customer["_mail"], f"TEST: {subject}", body)
        log_email(customer_id, f"test_{template_id}", f"TEST: {subject}", body, customer["_mail"], "sent")
        flash("Test-E-Mail wurde versendet.")
    except Exception as exc:
        log_email(customer_id, f"test_{template_id}", f"TEST: {subject}", body, customer["_mail"], "error", str(exc))
        flash(f"Test-E-Mail fehlgeschlagen: {exc}")
    return redirect(url_for("customer_detail", customer_id=customer_id))


@app.route("/automation/run", methods=["POST"])
@admin_required
def run_automation_now():
    result = run_automation_if_due(force=True)
    flash(result.get("summary") or "Automatiklauf wurde übersprungen oder gesperrt.")
    return redirect(url_for("index"))


@app.route("/export/customers.csv")
@admin_required
def export_customers():
    rows = get_db().execute("SELECT * FROM _Customers ORDER BY _name, _firstname").fetchall()
    output = io.StringIO()
    writer = csv.writer(output, delimiter=";")
    writer.writerow(["ID", "Vorname", "Nachname", "E-Mail", "Geburtstag", "Telefon", "Mobil", "Adresse", "PLZ", "Stadt", "Notizen"])
    for row in rows:
        writer.writerow([
            row["_id"], row["_firstname"], row["_name"], row["_mail"], row["_birthdate"], row["Customer_PersönlichesTelefon"],
            row["Customer_Mobiltelefon"], row["Customer_Adresse"], row["Customer_Postleitzahl"], row["Customer_Stadt"], row["_notes"]
        ])
    return Response(output.getvalue(), mimetype="text/csv", headers={"Content-Disposition": "attachment; filename=salon_karola_kunden.csv"})


@app.route("/import", methods=["GET", "POST"])
@admin_required
def import_customers():
    if request.method == "POST":
        file = request.files.get("csv_file")
        if not file or not file.filename:
            flash("Bitte eine CSV-Datei auswählen.")
            return redirect(url_for("import_customers"))

        content = file.stream.read().decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(content), delimiter=";")
        db = get_db()
        inserted = 0
        for row in reader:
            email = (row.get("E-Mail") or row.get("Email") or "").strip()
            firstname = (row.get("Vorname") or "").strip()
            lastname = (row.get("Nachname") or "").strip()
            if not (firstname or lastname or email):
                continue
            db.execute(
                """
                INSERT INTO _Customers(_name, _firstname, _mail, _birthdate, _notes, Customer_Adresse, Customer_PersönlichesTelefon, Customer_Mobiltelefon, Customer_Postleitzahl, Customer_Stadt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    lastname, firstname, email,
                    (row.get("Geburtstag") or "").strip() or None,
                    (row.get("Notizen") or "").strip(),
                    (row.get("Adresse") or "").strip(),
                    (row.get("Telefon") or "").strip(),
                    (row.get("Mobil") or "").strip(),
                    (row.get("PLZ") or "").strip(),
                    (row.get("Stadt") or "").strip(),
                ),
            )
            inserted += 1
        ensure_all_customer_bonus_cards(db)
        db.commit()
        flash(f"{inserted} Kontakte importiert.")
        return redirect(url_for("index"))
    return render_template("import.html", current_endpoint="import_customers")


@app.route("/logs")
@admin_required
def email_logs():
    logs = get_db().execute("SELECT * FROM email_log ORDER BY sent_at DESC LIMIT 200").fetchall()
    return render_template("logs.html", logs=logs, current_endpoint="email_logs")


# ---------- Template filters ----------
@app.template_filter("dt")
def format_dt(value):
    if not value:
        return "Kein Termin"
    try:
        dt_value = datetime.fromisoformat(str(value))
        return f"{format_day_label_de(dt_value.date())} {dt_value.strftime('%H:%M')}"
    except Exception:
        return str(value)


@app.template_filter("birthday")
def format_birthday(value):
    if not value:
        return "Kein Datum"
    try:
        return datetime.fromisoformat(str(value)).strftime("%d.%m.")
    except Exception:
        return str(value)


@app.template_filter("phone_href")
def format_phone_href(value):
    return phone_href(value)


@app.template_filter("staff_label")
def format_staff_label(value):
    return staff_display_name(value)


@app.context_processor
def inject_globals():
    ui_world = current_ui_world()
    endpoint_name = request.endpoint or ""
    sw_manual_page = endpoint_name == "test_service_worker"
    suppress_pwa_install = True
    return {
        "admin_name": session.get("admin_name"),
        "logged_in_staff": session.get("staff_name") or get_default_staff(),
        "is_admin": is_admin_session(),
        "is_employee_mode": ui_world == "staff",
        "ui_world": ui_world,
        "is_staff_world": ui_world == "staff",
        "is_admin_world": ui_world == "admin",
        "login_options": default_login_options(),
        "customer_activity_status": customer_activity_status,
        "customer_full_name": customer_full_name,
        "customer_lifecycle_label": customer_lifecycle_label,
        "customer_is_archived_row": customer_is_archived_row,
        "staff_display_name": staff_display_name,
        "whatsapp_link": whatsapp_link,
        "communication_template_text": communication_template_text,
        "communication_template_catalog": COMMUNICATION_TEMPLATE_CATALOG,
        "phone_href": phone_href,
        "customer_phone": customer_phone,
        "row_value": _row_value,
        "app_version": APP_VERSION,
        "staff_members": get_staff_members(),
        "simple_staff_members": staff_members_for_simple_mode(),
        "default_staff": get_default_staff(),
        "simple_default_staff": default_staff_for_simple_mode(),
        "passkeys_ready": passkeys_ready(),
        "service_presets": SERVICE_PRESETS,
        "safe_mode": SAFE_MODE,
        "enable_scheduler": ENABLE_SCHEDULER and not SAFE_MODE,
        "enable_service_worker": ENABLE_SERVICE_WORKER and not SAFE_MODE and not suppress_pwa_install,
        "allow_auto_service_worker_boot": False,
        "allow_manual_service_worker_controls": sw_manual_page,
        "suppress_pwa_install": suppress_pwa_install,
    }


def _record_scheduler_next_run(reason):
    job = scheduler.get_job("automation_loop") if scheduler.running else None
    next_run = job.next_run_time if job and job.next_run_time else None
    if not next_run:
        return ""
    next_run = next_run.astimezone(ZoneInfo(APP_TIMEZONE))
    if next_run <= datetime.now(ZoneInfo(APP_TIMEZONE)):
        app.logger.warning(
            "Scheduler-Zeit veraltet: job=automation_loop pid=%s reason=%s",
            os.getpid(), reason,
        )
        return ""
    value = next_run.isoformat(timespec="seconds")
    set_setting("automation:scheduler_next_run_at", value)
    set_setting("automation:scheduler_owner_pid", str(os.getpid()))
    app.logger.info(
        "Scheduler-Zeit: job=automation_loop pid=%s reason=%s next=%s",
        os.getpid(), reason, value,
    )
    return value


def _automation_scheduler_event(event):
    if event.job_id != "automation_loop":
        return
    scheduled = (
        event.scheduled_run_times[-1] if event.code == EVENT_JOB_SUBMITTED
        else event.scheduled_run_time
    )
    scheduled_at = scheduled.astimezone(ZoneInfo(APP_TIMEZONE)).isoformat(timespec="seconds")
    if event.code == EVENT_JOB_SUBMITTED:
        try:
            next_run = _record_scheduler_next_run("submitted")
        except Exception as exc:
            app.logger.error(
                "Scheduler-Statusfehler: job=automation_loop pid=%s type=%s",
                os.getpid(), type(exc).__name__,
            )
            next_run = ""
        app.logger.info(
            "Scheduler-Ereignis: job=automation_loop pid=%s event=submitted scheduled=%s next=%s",
            os.getpid(), scheduled_at, next_run or "unknown",
        )
    else:
        event_name = {
            EVENT_JOB_EXECUTED: "executed",
            EVENT_JOB_ERROR: "error",
            EVENT_JOB_MISSED: "missed",
        }.get(event.code, "unknown")
        app.logger.info(
            "Scheduler-Ereignis: job=automation_loop pid=%s event=%s scheduled=%s",
            os.getpid(), event_name, scheduled_at,
        )


def _ensure_scheduler_started():
    if SAFE_MODE or not ENABLE_SCHEDULER or scheduler.running:
        return
    if not acquire_scheduler_leader(DB_PATH.parent):
        return
    listener_registered = False
    try:
        interval_minutes = max(5, int(os.getenv("AUTOMATION_INTERVAL_MINUTES", "15")))
        scheduler.add_listener(
            _automation_scheduler_event,
            EVENT_JOB_SUBMITTED | EVENT_JOB_EXECUTED | EVENT_JOB_ERROR | EVENT_JOB_MISSED,
        )
        listener_registered = True
        scheduler.add_job(
            run_automation_if_due, "interval", minutes=interval_minutes,
            id="automation_loop", replace_existing=True, coalesce=True,
            max_instances=1, misfire_grace_time=60,
        )
        set_setting("automation:scheduler_interval_minutes", str(interval_minutes))
        scheduler.start()
        _record_scheduler_next_run("started")
    except Exception:
        if listener_registered:
            scheduler.remove_listener(_automation_scheduler_event)
        release_scheduler_leader()
        app.logger.exception("Scheduler konnte nicht gestartet werden")


def boot_app():
    global _BOOT_DONE
    if _BOOT_DONE:
        return
    try:
        ensure_persistent_storage_ready(require_writable=False)
        runtime_db = validate_runtime_database(require_customers_table=True)
    except Exception as exc:
        try:
            app.logger.error("Produktivschutz beim Start: %s", exc)
        except Exception:
            pass
        if production_like_runtime():
            raise
        runtime_db = {"customer_count": None}
    init_db()
    try:
        app.logger.info(
            "Boot abgeschlossen: secret_key_present=%s db_path=%s db_exists=%s customer_count=%s port=%s",
            bool((os.getenv("SECRET_KEY") or os.getenv("FLASK_SECRET_KEY"))),
            str(DB_PATH),
            DB_PATH.exists(),
            runtime_db.get("customer_count"),
            (os.getenv("PORT") or "").strip() or "n/a",
        )
    except Exception:
        pass
    ensure_default_admin(force_reset=False)
    if False:
        try:
            _ensure_vapid_keys()
        except Exception as exc:
            try:
                app.logger.warning("VAPID-Key-Erzeugung übersprungen: %s", exc)
            except Exception:
                pass
    _ensure_scheduler_started()
    _BOOT_DONE = True


# ---------- Database import / export ----------

def ensure_backup_dir_available():
    try:
        BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        return True
    except Exception as exc:
        try:
            app.logger.error("Backup-Ordner konnte nicht angelegt werden (%s): %s", BACKUP_DIR, exc)
        except Exception:
            pass
        return False


def close_live_db_connection():
    db = g.pop("db", None)
    if db is not None:
        db.close()


def timestamp_slug():
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def inspect_sqlite_database(path):
    info = {"tables": [], "counts": {}, "has_customers": False, "has_appointments": False, "has_templates": False}
    with sqlite3.connect(path) as conn:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()
        tables = [row[0] for row in rows]
        info["tables"] = tables
        info["has_customers"] = "_Customers" in tables
        info["has_appointments"] = "appointments" in tables
        info["has_templates"] = "_MailTemplates" in tables
        for table in ["_Customers", "appointments", "_MailTemplates", "email_log", "customer_tags", "staff_users"]:
            if table in tables:
                try:
                    if table == "_Customers":
                        info["counts"][table] = conn.execute(f"SELECT COUNT(*) FROM _Customers WHERE COALESCE(_name, '') <> '{MANUAL_PLACEHOLDER_LASTNAME}'").fetchone()[0]
                    else:
                        info["counts"][table] = conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
                except Exception:
                    info["counts"][table] = "—"
    return info


def direct_customer_count_from_file():
    try:
        info = inspect_sqlite_database(DB_PATH) if DB_PATH.exists() else None
        if info:
            return int(info.get("counts", {}).get("_Customers", 0) or 0)
    except Exception as exc:
        try:
            set_setting("dashboard:last_direct_count_error", str(exc))
        except Exception:
            pass
    return 0


def visible_customer_count(db=None):
    conn = db or get_db()
    try:
        row = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM _Customers WHERE {visible_customer_condition('_Customers')}"
        ).fetchone()
        return int((row["cnt"] if row and row["cnt"] is not None else 0))
    except Exception:
        return safe_count(
            "SELECT COUNT(*) FROM _Customers WHERE COALESCE(_name, '') <> ?",
            (MANUAL_PLACEHOLDER_LASTNAME,),
        )


def saved_customer_count(db=None):
    return visible_customer_count(db=db)


def backup_current_database(label="manual"):
    if not DB_PATH.exists():
        return None
    if not ensure_backup_dir_available():
        raise RuntimeError("Backup vor Import fehlgeschlagen: Backup-Ordner ist nicht verfügbar.")
    backup_path = BACKUP_DIR / f"salon_karola_{label}_{timestamp_slug()}.sqlite"
    # A filesystem copy can omit transactions still stored in SQLite's WAL.
    # The backup API takes a consistent snapshot while the app remains live.
    try:
        with closing(sqlite3.connect(DB_PATH.resolve().as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(backup_path)) as destination, destination:
                source.backup(destination)
                if destination.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise RuntimeError("Datenbanksicherung hat die Integritätsprüfung nicht bestanden.")
    except Exception:
        backup_path.unlink(missing_ok=True)
        raise
    return backup_path


def cleanup_old_backups(keep=AUTO_BACKUP_KEEP):
    files = sorted(BACKUP_DIR.glob("*.sqlite"), reverse=True)
    for extra in files[keep:]:
        extra.unlink(missing_ok=True)


def run_auto_backup_if_due(force=False):
    if not DB_PATH.exists():
        return None
    today_key = datetime.now().strftime("%Y-%m-%d")
    last_backup_key = get_setting("backup:last_auto_date")
    if not force and last_backup_key == today_key:
        return None
    backup_path = backup_current_database("auto")
    set_setting("backup:last_auto_date", today_key)
    if backup_path:
        set_setting("backup:last_auto_file", backup_path.name)
    cleanup_old_backups()
    return backup_path


def replace_database_from_upload(uploaded_file):
    # Requests can run concurrently in different Gunicorn workers. Closing the
    # current request's connection cannot quiesce the other processes; unlinking
    # the live database would split them across different SQLite files.
    if DB_PATH.exists():
        raise RuntimeError(
            "Online-Ersetzen der produktiven SQLite-Datenbank ist gesperrt. "
            "Wiederherstellung nur im Wartungsfenster bei gestopptem Dienst."
        )
    suffix = Path(uploaded_file.filename or "").suffix or ".sqlite"
    with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
        uploaded_file.save(tmp.name)
        tmp_path = Path(tmp.name)

    info = inspect_sqlite_database(tmp_path)
    if not info["has_customers"]:
        tmp_path.unlink(missing_ok=True)
        raise ValueError("Die importierte Datenbank enthält keine _Customers-Tabelle.")

    backup_path = backup_current_database("before_replace")
    close_live_db_connection()
    if DB_PATH.exists():
        DB_PATH.unlink()
    shutil.copy2(tmp_path, DB_PATH)
    tmp_path.unlink(missing_ok=True)
    init_db()
    ensure_default_admin(force_reset=False)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA wal_checkpoint(FULL)")
    return backup_path, inspect_sqlite_database(DB_PATH)


def merge_database_from_upload(uploaded_file):
    suffix = Path(uploaded_file.filename or "").suffix or ".sqlite"
    with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
        uploaded_file.save(tmp.name)
        tmp_path = Path(tmp.name)

    source_info = inspect_sqlite_database(tmp_path)
    if not source_info["has_customers"]:
        tmp_path.unlink(missing_ok=True)
        raise ValueError("Die importierte Datenbank enthält keine _Customers-Tabelle.")

    backup_path = backup_current_database("before_merge")
    init_db()
    ensure_default_admin(force_reset=False)
    dest = sqlite3.connect(DB_PATH)
    dest.row_factory = sqlite3.Row
    src = sqlite3.connect(tmp_path)
    src.row_factory = sqlite3.Row
    merged = {"customers": 0, "appointments": 0, "templates": 0}

    try:
        existing_keys = set()
        for row in dest.execute("SELECT _firstname, _name, COALESCE(_mail, '') as mail FROM _Customers"):
            existing_keys.add(((row["_firstname"] or "").strip().lower(), (row["_name"] or "").strip().lower(), (row["mail"] or "").strip().lower()))

        src_tables = set(source_info["tables"])

        if "_Customers" in src_tables:
            for row in src.execute("SELECT * FROM _Customers"):
                keys = row.keys()
                key = (
                    ((row["_firstname"] if "_firstname" in keys else "") or "").strip().lower(),
                    ((row["_name"] if "_name" in keys else "") or "").strip().lower(),
                    ((row["_mail"] if "_mail" in keys else "") or "").strip().lower(),
                )
                if key in existing_keys:
                    continue
                dest.execute(
                    """
                    INSERT INTO _Customers(_name, _firstname, _mail, _birthdate, _notes, Customer_Adresse, Customer_PersönlichesTelefon, Customer_Mobiltelefon, Customer_Postleitzahl, Customer_Stadt)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        row["_name"] if "_name" in keys else None,
                        row["_firstname"] if "_firstname" in keys else None,
                        row["_mail"] if "_mail" in keys else None,
                        row["_birthdate"] if "_birthdate" in keys else None,
                        row["_notes"] if "_notes" in keys else None,
                        row["Customer_Adresse"] if "Customer_Adresse" in keys else None,
                        row["Customer_PersönlichesTelefon"] if "Customer_PersönlichesTelefon" in keys else None,
                        row["Customer_Mobiltelefon"] if "Customer_Mobiltelefon" in keys else None,
                        row["Customer_Postleitzahl"] if "Customer_Postleitzahl" in keys else None,
                        row["Customer_Stadt"] if "Customer_Stadt" in keys else None,
                    ),
                )
                existing_keys.add(key)
                merged["customers"] += 1

        if "_MailTemplates" in src_tables:
            for row in src.execute("SELECT id, subject, body FROM _MailTemplates"):
                exists = dest.execute("SELECT 1 FROM _MailTemplates WHERE id = ?", (row["id"],)).fetchone()
                if exists:
                    dest.execute("UPDATE _MailTemplates SET subject = ?, body = ? WHERE id = ?", (row["subject"], row["body"], row["id"]))
                else:
                    dest.execute("INSERT INTO _MailTemplates(id, subject, body) VALUES (?, ?, ?)", (row["id"], row["subject"], row["body"]))
                    merged["templates"] += 1

        if "appointments" in src_tables and "_Customers" in src_tables:
            src_customers = src.execute("SELECT _id, _firstname, _name, COALESCE(_mail, '') as _mail FROM _Customers").fetchall()
            customer_map = {}
            for row in src_customers:
                key = (
                    (row["_firstname"] or "").strip().lower(),
                    (row["_name"] or "").strip().lower(),
                    (row["_mail"] or "").strip().lower(),
                )
                dest_customer = dest.execute(
                    """
                    SELECT _id FROM _Customers
                    WHERE lower(COALESCE(_firstname, '')) = ?
                      AND lower(COALESCE(_name, '')) = ?
                      AND lower(COALESCE(_mail, '')) = ?
                    LIMIT 1
                    """,
                    key,
                ).fetchone()
                if dest_customer:
                    customer_map[row["_id"]] = dest_customer["_id"]

            for row in src.execute("SELECT * FROM appointments"):
                mapped_customer = customer_map.get(row["customer_id"])
                if not mapped_customer:
                    continue
                duplicate = dest.execute(
                    "SELECT 1 FROM appointments WHERE customer_id = ? AND appointment_at = ? AND title = ? LIMIT 1",
                    (mapped_customer, row["appointment_at"], row["title"]),
                ).fetchone()
                if duplicate:
                    continue
                row_keys = row.keys()
                dest.execute(
                    """
                    INSERT INTO appointments(customer_id, title, appointment_at, notes, reminder_hours, reminder_sent_at, created_at, status, staff_name, created_by, updated_at, manual_firstname, manual_lastname, manual_phone, manual_email)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        mapped_customer,
                        row["title"],
                        row["appointment_at"],
                        row["notes"] if "notes" in row_keys else "",
                        row["reminder_hours"] if "reminder_hours" in row_keys else 24,
                        row["reminder_sent_at"] if "reminder_sent_at" in row_keys else None,
                        row["created_at"] if "created_at" in row_keys else datetime.now().isoformat(timespec="seconds"),
                        row["status"] if "status" in row_keys and row["status"] else "geplant",
                        row["staff_name"] if "staff_name" in row_keys and row["staff_name"] else DEFAULT_STAFF,
                        row["created_by"] if "created_by" in row_keys and row["created_by"] else (row["staff_name"] if "staff_name" in row_keys and row["staff_name"] else DEFAULT_STAFF),
                        row["updated_at"] if "updated_at" in row_keys and row["updated_at"] else (row["created_at"] if "created_at" in row_keys else datetime.now().isoformat(timespec="seconds")),
                        row["manual_firstname"] if "manual_firstname" in row_keys else "",
                        row["manual_lastname"] if "manual_lastname" in row_keys else "",
                        row["manual_phone"] if "manual_phone" in row_keys else "",
                        row["manual_email"] if "manual_email" in row_keys else "",
                    ),
                )
                merged["appointments"] += 1
        ensure_all_customer_bonus_cards(dest)
        dest.commit()
    finally:
        src.close()
        dest.close()
        tmp_path.unlink(missing_ok=True)

    return backup_path, merged, inspect_sqlite_database(DB_PATH)


@app.route("/database-tools", methods=["GET", "POST"])
@admin_required
def database_tools():
    try:
        ensure_persistent_storage_ready(require_writable=True)
    except Exception as exc:
        try:
            app.logger.error("Produktivschutz blockiert database-tools: %s", exc)
        except Exception:
            pass
        flash(explain_import_error(exc))
        return render_template("database_tools.html", db_info=None, backup_files=[], current_endpoint="database_tools", app_version=APP_VERSION)
    ensure_backup_dir_available()
    db_info = inspect_sqlite_database(DB_PATH) if DB_PATH.exists() else None
    backup_files = sorted(BACKUP_DIR.glob("*.sqlite"), reverse=True)[:10]
    if request.method == "POST":
        action = request.form.get("action", "replace")
        file = request.files.get("db_file")
        if not file or not file.filename:
            flash("Bitte eine Datenbank-Datei auswählen (.sqlite, .db oder .backup).")
            return redirect(url_for("database_tools"))

        ext = Path(file.filename).suffix.lower()
        if ext not in {".sqlite", ".db", ".backup"}:
            flash("Bitte eine gültige SQLite-Datei hochladen (.sqlite, .db oder .backup).")
            return redirect(url_for("database_tools"))

        try:
            if action == "merge":
                backup_path, merged, info_after = merge_database_from_upload(file)
                flash(
                    f"Datenbank zusammengeführt. Neue Kontakte: {merged['customers']}, neue Termine: {merged['appointments']}, neue Vorlagen: {merged['templates']}. Aktuell insgesamt: {info_after['counts'].get('_Customers', 0)} Kontakte. Backup: {backup_path.name if backup_path else 'keins'}"
                )
            else:
                backup_path, info_after = replace_database_from_upload(file)
                flash(
                    f"Datenbank komplett ersetzt. Aktuell: {info_after['counts'].get('_Customers', 0)} Kontakte und {info_after['counts'].get('appointments', 0)} Termine. Backup: {backup_path.name if backup_path else 'keins'}"
                )
        except Exception as exc:
            try:
                app.logger.exception("Datenbank-Import fehlgeschlagen (route=/database-tools, action=%s): %s", action, exc)
            except Exception:
                pass
            flash(explain_import_error(exc))
        return redirect(url_for("database_tools"))
    return render_template("database_tools.html", db_info=db_info, backup_files=backup_files, current_endpoint="database_tools", app_version=APP_VERSION)


@app.route("/database/export")
@admin_required
def export_database():
    init_db()
    if not DB_PATH.exists():
        flash("Es wurde noch keine Datenbank gefunden.")
        return redirect(url_for("database_tools"))
    return send_file(DB_PATH, as_attachment=True, download_name=f"salon_karola_export_{timestamp_slug()}.sqlite", mimetype="application/octet-stream")


@app.route("/database/backup-zip")
@admin_required
def export_database_zip():
    init_db()
    if not DB_PATH.exists():
        flash("Es wurde noch keine Datenbank gefunden.")
        return redirect(url_for("database_tools"))
    mem = io.BytesIO()
    with zipfile.ZipFile(mem, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(DB_PATH, arcname="salon_karola.db")
    mem.seek(0)
    return send_file(mem, as_attachment=True, download_name=f"salon_karola_backup_{timestamp_slug()}.zip", mimetype="application/zip")


@app.route("/database/backup/<path:filename>")
@admin_required
def download_backup(filename):
    file_path = (BACKUP_DIR / filename).resolve()
    backup_root = BACKUP_DIR.resolve()
    try:
        file_path.relative_to(backup_root)
    except ValueError:
        flash("Ungültiger Backup-Pfad.")
        return redirect(url_for("database_tools"))
    if not file_path.exists() or not file_path.is_file():
        flash("Backup-Datei wurde nicht gefunden.")
        return redirect(url_for("database_tools"))
    return send_file(file_path, as_attachment=True, download_name=file_path.name, mimetype="application/octet-stream")


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "run-jobs":
        init_db()
        result = scheduler_tick()
        print(result["summary"])
    else:
        boot_app()
        app.run(host="0.0.0.0", port=int(os.getenv("PORT", "5000")), debug=False)

# -*- coding: utf-8 -*-
