from __future__ import annotations

import csv
import hashlib
import hmac
import io
import json
import logging
import random
import secrets
import time
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit

from js import Object, Response as JSResponse
from pyodide.ffi import to_js
from workers import WorkerEntrypoint

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("party_api")

MAX_UPLOAD_BYTES = 5 * 1024 * 1024
SEED_BATCH_ID = "BSEED-INITIAL-30"
SEED_CSV = """Alternate Name ID,Party ID,Alternate Name Type,Full Name,First Name,Middle Name,Last Name,Record Status,Status Reason,Effective Start Date,Effective End Date,Is Deleted Flag,EDF Record Hash Key,EDF Pipeline Name,EDF Created By,EDF Created Timestamp,EDF Last Updated By,EDF Last Updated Timestamp
PAN00001,PTY10001,LEGAL,Dr. James Robert Smith MD,James,Robert,Smith,ACTIVE,VERIFIED,2022-01-15 00:00:00,9999-12-31 23:59:59,N,a1b2c3d4e5f60718293a4b5c6d7e8f90,emdm_sunshine_person_altname,svc_edf_etl,2024-03-10 08:15:22,svc_edf_etl,2026-01-12 14:22:05
PAN00002,PTY10001,PREFERRED,Jim Smith,Jim,,Smith,ACTIVE,HCP_PREFERENCE,2022-01-15 00:00:00,9999-12-31 23:59:59,N,b2c3d4e5f60718293a4b5c6d7e8f901a,emdm_sunshine_person_altname,svc_edf_etl,2024-03-10 08:15:22,svc_edf_etl,2026-01-12 14:22:05
PAN00003,PTY10002,MAIDEN,Elena Marie Rodriguez,Elena,Marie,Rodriguez,INACTIVE,MARRIAGE_NAME_CHANGE,2018-05-01 00:00:00,2023-06-30 23:59:59,N,c3d4e5f60718293a4b5c6d7e8f901a2b,emdm_sunshine_person_altname,svc_edf_etl,2024-03-10 08:15:25,svc_edf_mdm,2024-07-02 10:05:11
PAN00004,PTY10002,LEGAL,Elena Marie Thompson,Elena,Marie,Thompson,ACTIVE,VERIFIED_NPI,2023-07-01 00:00:00,9999-12-31 23:59:59,N,d4e5f60718293a4b5c6d7e8f901a2b3c,emdm_sunshine_person_altname,svc_edf_mdm,2024-07-02 10:05:11,svc_edf_mdm,2026-02-18 09:30:00
PAN00005,PTY10003,LICENSED,Rajesh Kumar Patel,Rajesh,Kumar,Patel,ACTIVE,STATE_BOARD_MATCH,2020-09-12 00:00:00,9999-12-31 23:59:59,N,e5f60718293a4b5c6d7e8f901a2b3c4d,emdm_sunshine_person_altname,svc_edf_etl,2024-03-11 04:00:12,svc_edf_etl,2025-11-20 16:45:33
PAN00006,PTY10003,ALIAS,Raj Patel,Raj,,Patel,ACTIVE,OPEN_PAYMENTS_REPORTED,2021-01-01 00:00:00,9999-12-31 23:59:59,N,f60718293a4b5c6d7e8f901a2b3c4d5e,emdm_sunshine_person_altname,svc_edf_etl,2024-03-11 04:00:12,svc_edf_etl,2025-11-20 16:45:33
PAN00007,PTY10004,LEGAL,Sarah Elizabeth Jenkins,Sarah,Elizabeth,Jenkins,ACTIVE,VERIFIED_NPI,2019-11-20 00:00:00,9999-12-31 23:59:59,N,0718293a4b5c6d7e8f901a2b3c4d5e6f,emdm_sunshine_person_altname,svc_edf_etl,2024-03-12 02:11:45,svc_edf_etl,2026-03-01 11:12:40
PAN00008,PTY10004,PREFERRED,Liz Jenkins,Liz,,Jenkins,INACTIVE,SUPERSEDED,2019-11-20 00:00:00,2025-01-15 23:59:59,Y,18293a4b5c6d7e8f901a2b3c4d5e6f70,emdm_sunshine_person_altname,svc_edf_etl,2024-03-12 02:11:45,svc_edf_dq,2025-01-16 07:00:00
PAN00009,PTY10005,LICENSED,Michael Anthony Russo,Michael,Anthony,Russo,ACTIVE,STATE_BOARD_MATCH,2021-04-01 00:00:00,9999-12-31 23:59:59,N,293a4b5c6d7e8f901a2b3c4d5e6f7081,emdm_sunshine_person_altname,svc_edf_etl,2024-03-15 06:30:00,svc_edf_etl,2026-04-05 13:15:20
PAN00010,PTY10005,ALIAS,Mike A. Russo,Mike,A.,Russo,ACTIVE,VENDOR_DISPUTE_MATCH,2022-06-10 00:00:00,9999-12-31 23:59:59,N,3a4b5c6d7e8f901a2b3c4d5e6f708192,emdm_sunshine_person_altname,svc_edf_etl,2024-03-15 06:30:00,svc_edf_etl,2026-04-05 13:15:20
PAN00011,PTY10006,LEGAL,Priya Nair Sharma,Priya,Nair,Sharma,ACTIVE,VERIFIED_NPI,2020-02-14 00:00:00,9999-12-31 23:59:59,N,4b5c6d7e8f901a2b3c4d5e6f708192a3,emdm_sunshine_person_altname,svc_edf_etl,2024-04-01 09:00:00,svc_edf_etl,2026-05-10 10:20:30
PAN00012,PTY10006,MAIDEN,Priya Nair,Priya,,Nair,INACTIVE,MARRIAGE_NAME_CHANGE,2016-08-01 00:00:00,2020-02-13 23:59:59,N,5c6d7e8f901a2b3c4d5e6f708192a3b4,emdm_sunshine_person_altname,svc_edf_etl,2024-04-01 09:00:00,svc_edf_etl,2024-04-01 09:00:00
PAN00013,PTY10007,LEGAL,David Wei Chen,David,Wei,Chen,ACTIVE,VERIFIED_NPI,2021-07-01 00:00:00,9999-12-31 23:59:59,N,6d7e8f901a2b3c4d5e6f708192a3b4c5,emdm_sunshine_person_altname,svc_edf_etl,2024-04-05 12:10:05,svc_edf_etl,2026-06-01 15:40:12
PAN00014,PTY10007,ALTERNATE_SPELLING,David W. Chen,David,W.,Chen,ACTIVE,CMS_OPEN_PAYMENTS,2021-07-01 00:00:00,9999-12-31 23:59:59,N,7e8f901a2b3c4d5e6f708192a3b4c5d6,emdm_sunshine_person_altname,svc_edf_etl,2024-04-05 12:10:05,svc_edf_etl,2026-06-01 15:40:12
PAN00015,PTY10008,LEGAL,Catherine Anne O'Connor,Catherine,Anne,O'Connor,ACTIVE,VERIFIED_NPI,2019-03-10 00:00:00,9999-12-31 23:59:59,N,8f901a2b3c4d5e6f708192a3b4c5d6e7,emdm_sunshine_person_altname,svc_edf_etl,2024-04-10 03:45:19,svc_edf_etl,2026-07-14 08:55:44
PAN00016,PTY10008,PREFERRED,Kate O'Connor,Kate,,O'Connor,ACTIVE,HCP_PREFERENCE,2020-01-01 00:00:00,9999-12-31 23:59:59,N,901a2b3c4d5e6f708192a3b4c5d6e7f8,emdm_sunshine_person_altname,svc_edf_etl,2024-04-10 03:45:19,svc_edf_etl,2026-07-14 08:55:44
PAN00017,PTY10009,LEGAL,Robert William Jackson Jr.,Robert,William,Jackson,ACTIVE,VERIFIED_NPI,2017-05-15 00:00:00,9999-12-31 23:59:59,N,a1b2c3d4e5f60718293a4b5c6d7e8f01,emdm_sunshine_person_altname,svc_edf_etl,2024-04-12 05:22:10,svc_edf_etl,2026-08-01 12:10:00
PAN00018,PTY10009,ALIAS,Bob Jackson,Bob,,Jackson,ACTIVE,CONFERENCE_BADGE,2021-09-01 00:00:00,9999-12-31 23:59:59,N,b2c3d4e5f60718293a4b5c6d7e8f0102,emdm_sunshine_person_altname,svc_edf_etl,2024-04-12 05:22:10,svc_edf_etl,2026-08-01 12:10:00
PAN00019,PTY10010,LEGAL,Fatima Al-Mansoor,Fatima,,Al-Mansoor,ACTIVE,VERIFIED_NPI,2022-08-20 00:00:00,9999-12-31 23:59:59,N,c3d4e5f60718293a4b5c6d7e8f010203,emdm_sunshine_person_altname,svc_edf_etl,2024-05-01 07:14:33,svc_edf_etl,2026-09-05 14:30:22
PAN00020,PTY10010,ALTERNATE_SPELLING,Fatima Al Mansoor,Fatima,,Al Mansoor,ACTIVE,CMS_OPEN_PAYMENTS,2022-08-20 00:00:00,9999-12-31 23:59:59,N,d4e5f60718293a4b5c6d7e8f01020304,emdm_sunshine_person_altname,svc_edf_etl,2024-05-01 07:14:33,svc_edf_etl,2026-09-05 14:30:22
PAN00021,PTY10011,LEGAL,William Henry Miller,William,Henry,Miller,ACTIVE,VERIFIED_NPI,2018-10-10 00:00:00,9999-12-31 23:59:59,N,e5f60718293a4b5c6d7e8f0102030405,emdm_sunshine_person_altname,svc_edf_etl,2024-05-10 10:00:00,svc_edf_etl,2026-10-01 09:45:10
PAN00022,PTY10011,PREFERRED,Bill Miller,Bill,,Miller,ACTIVE,HCP_PREFERENCE,2019-01-01 00:00:00,9999-12-31 23:59:59,N,f60718293a4b5c6d7e8f010203040506,emdm_sunshine_person_altname,svc_edf_etl,2024-05-10 10:00:00,svc_edf_etl,2026-10-01 09:45:10
PAN00023,PTY10012,LEGAL,Sophia Grace Martinez,Sophia,Grace,Martinez,ACTIVE,VERIFIED_NPI,2023-02-01 00:00:00,9999-12-31 23:59:59,N,0718293a4b5c6d7e8f01020304050607,emdm_sunshine_person_altname,svc_edf_etl,2024-06-01 11:20:00,svc_edf_etl,2026-11-02 16:00:00
PAN00024,PTY10012,LICENSED,Sofia Grace Martinez,Sofia,Grace,Martinez,ACTIVE,STATE_BOARD_TYPO,2023-02-01 00:00:00,9999-12-31 23:59:59,N,18293a4b5c6d7e8f0102030405060708,emdm_sunshine_person_altname,svc_edf_etl,2024-06-01 11:20:00,svc_edf_dq,2026-11-02 16:00:00
PAN00025,PTY10013,LEGAL,Amit Suresh Kulkarni,Amit,Suresh,Kulkarni,ACTIVE,VERIFIED_NPI,2020-06-15 00:00:00,9999-12-31 23:59:59,N,293a4b5c6d7e8f901a2b3c4d5e6f70809,emdm_sunshine_person_altname,svc_edf_etl,2024-06-15 08:05:14,svc_edf_etl,2026-12-01 10:15:20
PAN00026,PTY10013,ALIAS,A. S. Kulkarni,A.,S.,Kulkarni,ACTIVE,PUBLICATION_NAME,2020-06-15 00:00:00,9999-12-31 23:59:59,N,3a4b5c6d7e8f901a2b3c4d5e6f708090a,emdm_sunshine_person_altname,svc_edf_etl,2024-06-15 08:05:14,svc_edf_etl,2026-12-01 10:15:20
PAN00027,PTY10014,LEGAL,Margaret Rose Sullivan,Margaret,Rose,Sullivan,INACTIVE,RETIRED_HCP,2015-01-01 00:00:00,2024-12-31 23:59:59,N,4b5c6d7e8f901a2b3c4d5e6f708090a0b,emdm_sunshine_person_altname,svc_edf_etl,2024-07-01 09:30:00,svc_edf_mdm,2025-01-05 14:10:00
PAN00028,PTY10014,PREFERRED,Peggy Sullivan,Peggy,,Sullivan,INACTIVE,RETIRED_HCP,2015-01-01 00:00:00,2024-12-31 23:59:59,Y,5c6d7e8f901a2b3c4d5e6f708090a0b0c,emdm_sunshine_person_altname,svc_edf_etl,2024-07-01 09:30:00,svc_edf_mdm,2025-01-05 14:10:00
PAN00029,PTY10015,LEGAL,Thomas Edward Baker,Thomas,Edward,Baker,ACTIVE,VERIFIED_NPI,2021-11-01 00:00:00,9999-12-31 23:59:59,N,6d7e8f0102030405060708090a0b0c0d,emdm_sunshine_person_altname,svc_edf_etl,2024-07-10 04:15:00,svc_edf_etl,2026-12-10 11:30:45
PAN00030,PTY10015,PREFERRED,Tom Baker,Tom,,Baker,ACTIVE,HCP_PREFERENCE,2021-11-01 00:00:00,9999-12-31 23:59:59,N,7e8f0102030405060708090a0b0c0d0e,emdm_sunshine_person_altname,svc_edf_etl,2024-07-10 04:15:00,svc_edf_etl,2026-12-10 11:30:45
"""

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
META_COLS = [
    "api_seq",
    "api_row_checksum",
    "api_ingested_at",
    "api_batch_id",
    "api_change_type",
]
DOCS_HTML = """<!doctype html>
<html lang="en"><meta charset="utf-8"><title>Source API endpoints</title>
<body><h1>Source API endpoints</h1>
<p>Protected endpoints require the <code>X-API-Key</code> header.</p>
<ul>
<li>GET <code>/health</code> (public)</li>
<li>GET <code>/api/v1/status</code></li>
<li>GET <code>/api/v1/party-alternate-names?since_seq=0&amp;limit=100</code></li>
<li>POST <code>/api/v1/admin/upload</code> (multipart form field: <code>file</code>)</li>
<li>POST <code>/api/v1/admin/simulate-updates?count=3</code></li>
<li>POST <code>/api/v1/admin/reset</code></li>
<li>GET <code>/api/v1/admin/records?limit=100</code></li>
<li>GET <code>/api/v1/admin/batches?limit=20</code></li>
<li>GET <code>/api/v1/admin/request-log?limit=20</code></li>
</ul></body></html>"""


def _response_options(status: int, content_type: str):
    return to_js(
        {"status": status, "headers": {"content-type": content_type}},
        dict_converter=Object.fromEntries,
    )


def json_response(data, status: int = 200):
    return JSResponse.new(
        json.dumps(data, ensure_ascii=False),
        _response_options(status, "application/json; charset=utf-8"),
    )


def text_response(text: str, status: int = 200, content_type: str = "text/plain; charset=utf-8"):
    return JSResponse.new(text, _response_options(status, content_type))


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def row_checksum(row: dict) -> str:
    payload = "|".join((row.get(column) or "").strip() for column in DATA_COLS)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def parse_csv(text: str) -> tuple[list[tuple[int, dict]], list[str]]:
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff"), newline=""))
    headers = reader.fieldnames or []
    missing = [header for header in COLUMN_MAP if header not in headers]
    if missing:
        raise ValueError(f"Missing expected column(s): {', '.join(missing)}")

    parsed = []
    errors = []
    for row in reader:
        line = reader.line_num
        if None in row or any(value is None for value in row.values()):
            errors.append(f"line {line}: wrong number of fields, row skipped")
            continue
        clean = {
            column: (row.get(header) or "").strip() or None
            for header, column in COLUMN_MAP.items()
        }
        parsed.append((line, clean))
    return parsed, errors


def read_seed() -> list[tuple[int, dict]]:
    parsed, errors = parse_csv(SEED_CSV)
    if errors:
        raise ValueError(f"Invalid seed CSV: {errors[0]}")
    return parsed


def d1_rows(result) -> list[dict]:
    rows = result.results
    if hasattr(rows, "to_py"):
        rows = rows.to_py()
    return [row.copy() if hasattr(row, "copy") else row for row in rows]


async def d1_first(database, sql: str, *parameters):
    statement = database.prepare(sql)
    if parameters:
        statement = statement.bind(*parameters)
    row = await statement.first()
    return row.copy() if row is not None else None


async def ensure_seed(database) -> None:
    count = await d1_first(database, "SELECT COUNT(*) AS count FROM party_alternate_name")
    if count["count"]:
        return

    parsed = read_seed()
    ingested_at = utcnow()
    statements = []
    columns = DATA_COLS + META_COLS
    placeholders = ", ".join("?" for _ in columns)
    insert_sql = (
        f"INSERT OR IGNORE INTO party_alternate_name ({', '.join(columns)}) "
        f"VALUES ({placeholders})"
    )
    for seq, (_, row) in enumerate(parsed, start=1):
        values = [row[column] for column in DATA_COLS]
        values.extend([seq, row_checksum(row), ingested_at, SEED_BATCH_ID, "INSERT"])
        statements.append(database.prepare(insert_sql).bind(*values))

    statements.append(
        database.prepare(
            "INSERT OR IGNORE INTO upload_batch "
            "(batch_id, source, filename, received_at, rows_received, inserted, updated, "
            "unchanged, rejected, status, max_seq_after, errors) "
            "VALUES (?, 'seed', 'seed_initial_30.csv', ?, ?, ?, 0, 0, 0, 'SUCCESS', ?, NULL)"
        ).bind(SEED_BATCH_ID, ingested_at, len(parsed), len(parsed), len(parsed))
    )
    await database.batch(statements)


async def lookup_existing(database, rows: list[tuple[int, dict]]) -> dict[str, dict]:
    identifiers = [row["alternate_name_id"] for _, row in rows if row["alternate_name_id"]]
    existing = {}
    for offset in range(0, len(identifiers), 90):
        chunk = identifiers[offset : offset + 90]
        placeholders = ", ".join("?" for _ in chunk)
        result = await database.prepare(
            "SELECT alternate_name_id, api_row_checksum "
            f"FROM party_alternate_name WHERE alternate_name_id IN ({placeholders})"
        ).bind(*chunk).all()
        for row in d1_rows(result):
            existing[row["alternate_name_id"]] = row
    return existing


async def ingest(
    database,
    parsed: list[tuple[int, dict]],
    parse_errors: list[str],
    source: str,
    filename: str | None,
) -> dict:
    batch_id = f"B{datetime.now(timezone.utc):%Y%m%d%H%M%S}-{secrets.token_hex(3)}"
    received_at = utcnow()
    errors = list(parse_errors)
    rows_received = len(parsed) + len(parse_errors)

    latest = {}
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

    valid_rows = list(latest.values())
    existing = await lookup_existing(database, valid_rows)
    inserted = updated = unchanged = 0
    statements = []
    placeholders = ", ".join("?" for _ in DATA_COLS)
    value_sql = (
        f"({placeholders}, "
        "(SELECT COALESCE(MAX(api_seq), 0) + 1 FROM party_alternate_name), ?, ?, ?, 'INSERT')"
    )
    insert_columns = DATA_COLS + META_COLS
    update_columns = [column for column in DATA_COLS if column != "alternate_name_id"]
    update_columns += [
        "api_seq",
        "api_row_checksum",
        "api_ingested_at",
        "api_batch_id",
        "api_change_type",
    ]
    update_sql = ", ".join(
        f"{column} = (SELECT COALESCE(MAX(api_seq), 0) + 1 FROM party_alternate_name)"
        if column == "api_seq"
        else f"{column} = 'UPDATE'"
        if column == "api_change_type"
        else f"{column} = excluded.{column}"
        for column in update_columns
    )
    upsert_sql = (
        f"INSERT INTO party_alternate_name ({', '.join(insert_columns)}) VALUES {value_sql} "
        f"ON CONFLICT(alternate_name_id) DO UPDATE SET {update_sql}"
    )

    for _, row in latest.values():
        checksum = row_checksum(row)
        old = existing.get(row["alternate_name_id"])
        if old is not None and old["api_row_checksum"] == checksum:
            unchanged += 1
            continue
        if old is None:
            inserted += 1
        else:
            updated += 1
        values = [row[column] for column in DATA_COLS]
        values.extend([checksum, received_at, batch_id])
        statements.append(database.prepare(upsert_sql).bind(*values))

    status = "SUCCESS" if not errors else "PARTIAL"
    # Keep the batch audit atomic with the row changes.
    statements.append(
        database.prepare(
            "INSERT INTO upload_batch "
            "(batch_id, source, filename, received_at, rows_received, inserted, updated, "
            "unchanged, rejected, status, max_seq_after, errors) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
            "(SELECT COALESCE(MAX(api_seq), 0) FROM party_alternate_name), ?)"
        ).bind(
            batch_id,
            source,
            filename,
            received_at,
            rows_received,
            inserted,
            updated,
            unchanged,
            len(errors),
            status,
            json.dumps(errors[:50]) if errors else None,
        )
    )
    await database.batch(statements)
    max_seq = await d1_first(
        database, "SELECT COALESCE(MAX(api_seq), 0) AS max_seq FROM party_alternate_name"
    )
    log.info(
        "batch %s source=%s received=%d inserted=%d updated=%d unchanged=%d rejected=%d max_seq=%d",
        batch_id,
        source,
        rows_received,
        inserted,
        updated,
        unchanged,
        len(errors),
        max_seq["max_seq"],
    )
    return {
        "batch_id": batch_id,
        "source": source,
        "filename": filename,
        "status": status,
        "rows_received": rows_received,
        "inserted": inserted,
        "updated": updated,
        "unchanged": unchanged,
        "rejected": len(errors),
        "errors": errors[:50],
        "max_seq_after": max_seq["max_seq"],
    }


async def log_request(database, endpoint, client, since_seq, limit, rows_returned, next_since, duration_ms):
    await database.prepare(
        "INSERT INTO request_log "
        "(ts, endpoint, client, since_seq, page_limit, rows_returned, next_since_seq, duration_ms) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
    ).bind(
        utcnow(),
        endpoint,
        client,
        since_seq,
        limit,
        rows_returned,
        next_since,
        round(duration_ms, 2),
    ).run()


def int_query(params: dict, key: str, default: int, minimum: int, maximum: int) -> int:
    try:
        value = int(params.get(key, [str(default)])[0])
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{key} must be an integer") from exc
    if value < minimum or value > maximum:
        raise ValueError(f"{key} must be between {minimum} and {maximum}")
    return value


class Default(WorkerEntrypoint):
    async def fetch(self, request):
        url = urlsplit(str(request.url))
        path = url.path
        method = str(request.method).upper()
        params = parse_qs(url.query)

        if path == "/health" and method == "GET":
            return json_response({"status": "ok"})
        if path == "/docs" and method == "GET":
            return text_response(DOCS_HTML, content_type="text/html; charset=utf-8")

        if path.startswith("/api/v1/"):
            if not getattr(self.env, "API_KEY", None):
                return json_response({"detail": "API_KEY is not configured"}, 503)
            if not self._authorized(request):
                return json_response({"detail": "Missing or invalid X-API-Key header"}, 401)
            return await self._api(request, path, method, params)

        return await self.env.ASSETS.fetch(request)

    def _authorized(self, request) -> bool:
        expected = getattr(self.env, "API_KEY", None)
        supplied = request.headers.get("X-API-Key")
        if not expected or not supplied:
            return False
        return hmac.compare_digest(str(supplied), str(expected))

    async def _api(self, request, path: str, method: str, params: dict):
        database = self.env.DB

        if path not in {
            "/api/v1/status",
            "/api/v1/party-alternate-names",
            "/api/v1/admin/upload",
            "/api/v1/admin/simulate-updates",
            "/api/v1/admin/reset",
            "/api/v1/admin/records",
            "/api/v1/admin/batches",
            "/api/v1/admin/request-log",
        }:
            return json_response({"detail": "Not found"}, 404)

        if path == "/api/v1/admin/reset" and method == "POST":
            await database.batch(
                [
                    database.prepare("DELETE FROM party_alternate_name"),
                    database.prepare("DELETE FROM upload_batch"),
                    database.prepare("DELETE FROM request_log"),
                ]
            )
            result = await ingest(database, read_seed(), [], "seed", "seed_initial_30.csv")
            return json_response(result)

        await ensure_seed(database)

        if path == "/api/v1/status" and method == "GET":
            row = await d1_first(
                database,
                "SELECT COUNT(*) AS total_rows, "
                "COALESCE(SUM(is_deleted_flag = 'N'), 0) AS not_deleted, "
                "COALESCE(SUM(is_deleted_flag = 'Y'), 0) AS soft_deleted, "
                "COALESCE(MAX(api_seq), 0) AS max_api_seq, MAX(api_ingested_at) AS last_ingest_at "
                "FROM party_alternate_name",
            )
            batches = await d1_first(database, "SELECT COUNT(*) AS count FROM upload_batch")
            pulls = await d1_first(database, "SELECT COUNT(*) AS count FROM request_log")
            last_pull = await d1_first(database, "SELECT MAX(ts) AS last_pull_at FROM request_log")
            return json_response(
                {
                    **row,
                    "batches": batches["count"],
                    "pull_requests": pulls["count"],
                    "last_pull_at": last_pull["last_pull_at"],
                }
            )

        if path == "/api/v1/party-alternate-names" and method == "GET":
            try:
                since_seq = int_query(params, "since_seq", 0, 0, 2**53 - 1)
                limit = int_query(params, "limit", 100, 1, 1000)
            except ValueError as exc:
                return json_response({"detail": str(exc)}, 422)
            started = time.perf_counter()
            result = await database.prepare(
                "SELECT * FROM party_alternate_name WHERE api_seq > ? ORDER BY api_seq ASC LIMIT ?"
            ).bind(since_seq, limit + 1).all()
            rows = d1_rows(result)
            has_more = len(rows) > limit
            data = rows[:limit]
            next_since = data[-1]["api_seq"] if data else since_seq
            max_seq = await d1_first(
                database, "SELECT COALESCE(MAX(api_seq), 0) AS max_seq FROM party_alternate_name"
            )
            client = (
                request.headers.get("X-Client-Name")
                or request.headers.get("CF-Connecting-IP")
            )
            await log_request(
                database,
                "pull",
                client,
                since_seq,
                limit,
                len(data),
                next_since,
                (time.perf_counter() - started) * 1000,
            )
            return json_response(
                {
                    "data": data,
                    "count": len(data),
                    "since_seq": since_seq,
                    "next_since_seq": next_since,
                    "has_more": has_more,
                    "max_seq_available": max_seq["max_seq"],
                    "as_of": utcnow(),
                }
            )

        if path == "/api/v1/admin/upload" and method == "POST":
            form = await request.form_data()
            uploaded = form.get("file")
            if uploaded is None or not hasattr(uploaded, "text") or not hasattr(uploaded, "size"):
                return json_response({"detail": "A CSV file is required"}, 422)
            if int(uploaded.size) > MAX_UPLOAD_BYTES:
                return json_response({"detail": "File larger than 5 MB"}, 413)
            filename = str(uploaded.name) if uploaded.name else None
            raw = await uploaded.bytes()
            try:
                text = raw.decode("utf-8-sig")
            except UnicodeDecodeError as exc:
                return json_response({"detail": f"File is not valid UTF-8: {exc}"}, 400)
            try:
                parsed, errors = parse_csv(text)
            except ValueError as exc:
                return json_response({"detail": str(exc)}, 400)
            if not parsed:
                return json_response({"detail": "No data rows found in file"}, 400)
            return json_response(await ingest(database, parsed, errors, "upload", filename))

        if path == "/api/v1/admin/simulate-updates" and method == "POST":
            try:
                count = int_query(params, "count", 3, 1, 20)
            except ValueError as exc:
                return json_response({"detail": str(exc)}, 422)
            result = await database.prepare(
                "SELECT * FROM party_alternate_name WHERE is_deleted_flag = 'N' "
                "ORDER BY RANDOM() LIMIT ?"
            ).bind(count).all()
            rows = d1_rows(result)
            if not rows:
                return json_response(
                    {"detail": "No eligible (non-deleted) rows to update"}, 409
                )
            now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            changed = []
            for row in rows:
                if random.random() < 0.25:
                    row.update(
                        record_status="INACTIVE",
                        status_reason="SOFT_DELETED_SIM",
                        is_deleted_flag="Y",
                        effective_end_date=now,
                    )
                else:
                    row["status_reason"] = random.choice(
                        ["RE_VERIFIED", "SOURCE_REFRESH", "STEWARD_REVIEWED"]
                    )
                row["edf_last_updated_by"] = "svc_edf_sim"
                row["edf_last_updated_timestamp"] = now
                row["edf_record_hash_key"] = hashlib.md5(
                    "|".join((row[column] or "") for column in DATA_COLS[:12]).encode("utf-8")
                ).hexdigest()
                changed.append((0, row))
            return json_response(await ingest(database, changed, [], "simulate", f"simulate_{count}_updates"))

        if path == "/api/v1/admin/records" and method == "GET":
            try:
                limit = int_query(params, "limit", 100, 1, 500)
            except ValueError as exc:
                return json_response({"detail": str(exc)}, 422)
            result = await database.prepare(
                "SELECT * FROM party_alternate_name ORDER BY api_seq DESC LIMIT ?"
            ).bind(limit).all()
            return json_response({"data": d1_rows(result)})

        if path == "/api/v1/admin/batches" and method == "GET":
            try:
                limit = int_query(params, "limit", 20, 1, 200)
            except ValueError as exc:
                return json_response({"detail": str(exc)}, 422)
            result = await database.prepare(
                "SELECT * FROM upload_batch ORDER BY received_at DESC, rowid DESC LIMIT ?"
            ).bind(limit).all()
            batches = d1_rows(result)
            for batch in batches:
                batch["errors"] = json.loads(batch["errors"]) if batch["errors"] else []
            return json_response({"data": batches})

        if path == "/api/v1/admin/request-log" and method == "GET":
            try:
                limit = int_query(params, "limit", 20, 1, 200)
            except ValueError as exc:
                return json_response({"detail": str(exc)}, 422)
            result = await database.prepare(
                "SELECT * FROM request_log ORDER BY id DESC LIMIT ?"
            ).bind(limit).all()
            return json_response({"data": d1_rows(result)})

        return json_response({"detail": "Method not allowed"}, 405)
