"""SQLite storage and ingest logic for the incremental party-alternate-name source.

Core idea: every row that is inserted or changed gets a new, monotonically increasing
`api_seq`. Consumers (e.g. a Databricks job) keep a watermark = highest api_seq they have
processed and ask the API only for rows with api_seq > watermark.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import os
import random
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("party_api")

BASE_DIR = Path(__file__).resolve().parent.parent
SEED_FILE = BASE_DIR / "seed" / "seed_initial_30.csv"
DB_PATH = Path(os.getenv("DB_PATH", BASE_DIR / "data" / "app.db"))

# CSV header -> JSON / column name (snake_case is friendlier for Spark)
COLUMN_MAP = {
    "Alternate Name ID": "alternate_name_id",
    "Party ID": "party_id",
    "Alternate Name Type": "alternate_name_type",
    "Full Name": "full_name",
    "First Name": "first_name",
    "Middle Name": "middle_name",
    "Last Name": "last_name",
    "Record Status": "record_status",
    "Status Reason": "status_reason",
    "Effective Start Date": "effective_start_date",
    "Effective End Date": "effective_end_date",
    "Is Deleted Flag": "is_deleted_flag",
    "EDF Record Hash Key": "edf_record_hash_key",
    "EDF Pipeline Name": "edf_pipeline_name",
    "EDF Created By": "edf_created_by",
    "EDF Created Timestamp": "edf_created_timestamp",
    "EDF Last Updated By": "edf_last_updated_by",
    "EDF Last Updated Timestamp": "edf_last_updated_timestamp",
}
DATA_COLS = list(COLUMN_MAP.values())
META_COLS = ["api_seq", "api_row_checksum", "api_ingested_at", "api_batch_id", "api_change_type"]
ALL_COLS = DATA_COLS + META_COLS

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS party_alternate_name (
    alternate_name_id TEXT PRIMARY KEY,
    {', '.join(f'{c} TEXT' for c in DATA_COLS if c != 'alternate_name_id')},
    api_seq INTEGER NOT NULL UNIQUE,
    api_row_checksum TEXT NOT NULL,
    api_ingested_at TEXT NOT NULL,
    api_batch_id TEXT NOT NULL,
    api_change_type TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS upload_batch (
    batch_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    filename TEXT,
    received_at TEXT NOT NULL,
    rows_received INTEGER NOT NULL,
    inserted INTEGER NOT NULL,
    updated INTEGER NOT NULL,
    unchanged INTEGER NOT NULL,
    rejected INTEGER NOT NULL,
    status TEXT NOT NULL,
    max_seq_after INTEGER NOT NULL,
    errors TEXT
);
CREATE TABLE IF NOT EXISTS request_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    client TEXT,
    since_seq INTEGER,
    page_limit INTEGER,
    rows_returned INTEGER,
    next_since_seq INTEGER,
    duration_ms REAL
);
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    # isolation_level=None -> autocommit; write paths open explicit transactions.
    # check_same_thread=False: FastAPI may run the get_conn dependency and the endpoint on different
    # threadpool threads. Safe because every request gets its own connection and uses it sequentially.
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def row_checksum(row: dict) -> str:
    """SHA-256 over every business/EDF column. Changes if anything in the row changes."""
    payload = "|".join((row.get(c) or "").strip() for c in DATA_COLS)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def parse_csv(raw: bytes) -> tuple[list[tuple[int, dict]], list[str]]:
    """Return ([(line_no, row_dict)], [error strings]). Raises ValueError on bad headers."""
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError(f"File is not valid UTF-8: {exc}") from exc
    reader = csv.DictReader(io.StringIO(text, newline=""))
    headers = reader.fieldnames or []
    missing = [h for h in COLUMN_MAP if h not in headers]
    if missing:
        raise ValueError(f"Missing expected column(s): {', '.join(missing)}")
    parsed, errors = [], []
    for row in reader:
        line = reader.line_num
        if None in row or any(v is None for v in row.values()):
            errors.append(f"line {line}: wrong number of fields, row skipped")
            continue
        clean = {}
        for header, col in COLUMN_MAP.items():
            val = (row.get(header) or "").strip()
            clean[col] = val or None  # blank -> null
        parsed.append((line, clean))
    return parsed, errors


def ingest(conn, parsed, parse_errors, source: str, filename: str | None) -> dict:
    """Upsert rows by alternate_name_id. New/changed rows get a fresh api_seq."""
    batch_id = f"B{datetime.now(timezone.utc):%Y%m%d%H%M%S}-{uuid.uuid4().hex[:6]}"
    now = utcnow()
    errors = list(parse_errors)
    rows_received = len(parsed) + len(parse_errors)

    latest: dict[str, tuple[int, dict]] = {}
    for line, row in parsed:
        key = row["alternate_name_id"]
        if not key:
            errors.append(f"line {line}: missing Alternate Name ID, row skipped")
            continue
        if row["is_deleted_flag"] not in ("Y", "N"):
            errors.append(f"line {line}: Is Deleted Flag must be Y or N ({key}), row skipped")
            continue
        if key in latest:
            errors.append(f"line {latest[key][0]}: duplicate key {key} in file, superseded by line {line}")
        latest[key] = (line, row)

    inserted = updated = unchanged = 0
    conn.execute("BEGIN IMMEDIATE")
    try:
        seq = conn.execute("SELECT COALESCE(MAX(api_seq), 0) FROM party_alternate_name").fetchone()[0]
        for key, (_line, row) in latest.items():
            checksum = row_checksum(row)
            existing = conn.execute(
                "SELECT api_row_checksum FROM party_alternate_name WHERE alternate_name_id = ?", (key,)
            ).fetchone()
            if existing is None:
                seq += 1
                cols = DATA_COLS + META_COLS
                vals = [row[c] for c in DATA_COLS] + [seq, checksum, now, batch_id, "INSERT"]
                conn.execute(
                    f"INSERT INTO party_alternate_name ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                    vals,
                )
                inserted += 1
            elif existing[0] == checksum:
                unchanged += 1
            else:
                seq += 1
                set_cols = [c for c in DATA_COLS if c != "alternate_name_id"] + META_COLS
                vals = [row[c] for c in DATA_COLS if c != "alternate_name_id"] + [seq, checksum, now, batch_id, "UPDATE"]
                conn.execute(
                    f"UPDATE party_alternate_name SET {', '.join(f'{c} = ?' for c in set_cols)} "
                    "WHERE alternate_name_id = ?",
                    vals + [key],
                )
                updated += 1
        status = "SUCCESS" if not errors else "PARTIAL"
        conn.execute(
            "INSERT INTO upload_batch (batch_id, source, filename, received_at, rows_received, inserted, updated,"
            " unchanged, rejected, status, max_seq_after, errors) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (batch_id, source, filename, now, rows_received, inserted, updated, unchanged,
             len(errors), status, seq, json.dumps(errors[:50]) if errors else None),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise

    log.info("batch %s source=%s file=%s received=%d inserted=%d updated=%d unchanged=%d rejected=%d max_seq=%d",
             batch_id, source, filename, rows_received, inserted, updated, unchanged, len(errors), seq)
    return {
        "batch_id": batch_id, "source": source, "filename": filename, "status": status,
        "rows_received": rows_received, "inserted": inserted, "updated": updated,
        "unchanged": unchanged, "rejected": len(errors), "errors": errors[:50], "max_seq_after": seq,
    }


def load_seed(conn) -> dict:
    parsed, errors = parse_csv(SEED_FILE.read_bytes())
    return ingest(conn, parsed, errors, "seed", SEED_FILE.name)


def init_db() -> None:
    conn = connect()
    try:
        conn.executescript(SCHEMA)
        if conn.execute("SELECT COUNT(*) FROM party_alternate_name").fetchone()[0] == 0:
            load_seed(conn)
    finally:
        conn.close()


def reset(conn) -> dict:
    conn.execute("BEGIN IMMEDIATE")
    try:
        for table in ("party_alternate_name", "upload_batch", "request_log"):
            conn.execute(f"DELETE FROM {table}")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return load_seed(conn)


def simulate_updates(conn, count: int) -> dict | None:
    """Mutate a few existing rows (status change or soft delete) so you can practise MERGE updates."""
    rows = conn.execute(
        "SELECT * FROM party_alternate_name WHERE is_deleted_flag = 'N' ORDER BY RANDOM() LIMIT ?", (count,)
    ).fetchall()
    if not rows:
        return None
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    changed = []
    for r in rows:
        d = {c: r[c] for c in DATA_COLS}
        if random.random() < 0.25:
            d.update(record_status="INACTIVE", status_reason="SOFT_DELETED_SIM", is_deleted_flag="Y",
                     effective_end_date=now)
        else:
            d["status_reason"] = random.choice(["RE_VERIFIED", "SOURCE_REFRESH", "STEWARD_REVIEWED"])
        d["edf_last_updated_by"] = "svc_edf_sim"
        d["edf_last_updated_timestamp"] = now
        d["edf_record_hash_key"] = hashlib.md5(
            "|".join((d[c] or "") for c in DATA_COLS[:12]).encode("utf-8")
        ).hexdigest()
        changed.append((0, d))
    return ingest(conn, changed, [], "simulate", f"simulate_{count}_updates")


def log_request(conn, endpoint, client, since_seq, page_limit, rows_returned, next_since_seq, duration_ms) -> None:
    conn.execute(
        "INSERT INTO request_log (ts, endpoint, client, since_seq, page_limit, rows_returned, next_since_seq,"
        " duration_ms) VALUES (?,?,?,?,?,?,?,?)",
        (utcnow(), endpoint, client, since_seq, page_limit, rows_returned, next_since_seq, round(duration_ms, 2)),
    )


def get_status(conn) -> dict:
    total, active, deleted, max_seq, last_ingest = conn.execute(
        "SELECT COUNT(*), SUM(is_deleted_flag='N'), SUM(is_deleted_flag='Y'), COALESCE(MAX(api_seq),0),"
        " MAX(api_ingested_at) FROM party_alternate_name"
    ).fetchone()
    batches = conn.execute("SELECT COUNT(*) FROM upload_batch").fetchone()[0]
    pulls = conn.execute("SELECT COUNT(*) FROM request_log").fetchone()[0]
    last_pull = conn.execute("SELECT MAX(ts) FROM request_log").fetchone()[0]
    return {
        "total_rows": total, "not_deleted": active or 0, "soft_deleted": deleted or 0,
        "max_api_seq": max_seq, "last_ingest_at": last_ingest, "batches": batches,
        "pull_requests": pulls, "last_pull_at": last_pull,
    }
