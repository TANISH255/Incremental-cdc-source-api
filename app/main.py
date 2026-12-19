"""FastAPI source system exposing party alternate names incrementally.

Run:  API_KEY=my-secret uvicorn app.main:app --reload
Docs: http://localhost:8000/docs      UI: http://localhost:8000/
"""
from __future__ import annotations

import json
import logging
import os
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, File, Header, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse

from . import db

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("party_api")

API_KEY = os.getenv("API_KEY", "dev-key-change-me")
MAX_UPLOAD_BYTES = 5 * 1024 * 1024
STATIC_DIR = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.init_db()
    if API_KEY == "dev-key-change-me":
        log.warning("Using the default API key. Set the API_KEY environment variable before exposing this.")
    yield


app = FastAPI(
    title="Party Alternate Name Source API",
    description="Incremental source for a Databricks practice pipeline. Pull with `since_seq`.",
    version="1.0.0",
    lifespan=lifespan,
)


def require_key(x_api_key: str | None = Header(default=None)) -> None:
    if not x_api_key or not secrets.compare_digest(x_api_key, API_KEY):
        raise HTTPException(status_code=401, detail="Missing or invalid X-API-Key header")


def get_conn():
    conn = db.connect()
    try:
        yield conn
    finally:
        conn.close()


def _record(row) -> dict:
    return {c: row[c] for c in db.ALL_COLS}


# ---------------------------------------------------------------- public / UI
@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health", tags=["ops"])
def health():
    return {"status": "ok"}


# ---------------------------------------------------------------- consumer API
@app.get("/api/v1/party-alternate-names", tags=["consumer"], dependencies=[Depends(require_key)])
def pull_records(
    request: Request,
    since_seq: int = Query(0, ge=0, description="Watermark: return rows with api_seq greater than this"),
    limit: int = Query(100, ge=1, le=1000),
    conn=Depends(get_conn),
):
    """Incremental pull. Loop until `has_more` is false, then store `next_since_seq` as your new watermark."""
    started = time.perf_counter()
    rows = conn.execute(
        "SELECT * FROM party_alternate_name WHERE api_seq > ? ORDER BY api_seq ASC LIMIT ?",
        (since_seq, limit + 1),
    ).fetchall()
    has_more = len(rows) > limit
    rows = rows[:limit]
    data = [_record(r) for r in rows]
    next_since = data[-1]["api_seq"] if data else since_seq
    max_seq = conn.execute("SELECT COALESCE(MAX(api_seq), 0) FROM party_alternate_name").fetchone()[0]
    client = request.headers.get("x-client-name") or (request.client.host if request.client else None)
    db.log_request(conn, "pull", client, since_seq, limit, len(data), next_since,
                   (time.perf_counter() - started) * 1000)
    log.info("pull client=%s since_seq=%d limit=%d returned=%d next=%d has_more=%s",
             client, since_seq, limit, len(data), next_since, has_more)
    return {
        "data": data,
        "count": len(data),
        "since_seq": since_seq,
        "next_since_seq": next_since,
        "has_more": has_more,
        "max_seq_available": max_seq,
        "as_of": db.utcnow(),
    }


@app.get("/api/v1/status", tags=["consumer"], dependencies=[Depends(require_key)])
def status(conn=Depends(get_conn)):
    return db.get_status(conn)


# ---------------------------------------------------------------- admin (used by the UI)
@app.post("/api/v1/admin/upload", tags=["admin"], dependencies=[Depends(require_key)])
def upload(file: UploadFile = File(...), conn=Depends(get_conn)):
    """Upload a CSV with the same 18 headers. Unknown IDs are inserted, changed rows updated, identical rows ignored."""
    raw = file.file.read(MAX_UPLOAD_BYTES + 1)
    if len(raw) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="File larger than 5 MB")
    try:
        parsed, errors = db.parse_csv(raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not parsed:
        raise HTTPException(status_code=400, detail="No data rows found in file")
    return db.ingest(conn, parsed, errors, "upload", file.filename)


@app.post("/api/v1/admin/simulate-updates", tags=["admin"], dependencies=[Depends(require_key)])
def simulate(count: int = Query(3, ge=1, le=20), conn=Depends(get_conn)):
    """Change a few existing rows (status reason or soft delete) so your pipeline sees real UPDATEs."""
    result = db.simulate_updates(conn, count)
    if result is None:
        raise HTTPException(status_code=409, detail="No eligible (non-deleted) rows to update")
    return result


@app.post("/api/v1/admin/reset", tags=["admin"], dependencies=[Depends(require_key)])
def reset(conn=Depends(get_conn)):
    """Wipe everything and reload the initial 30 rows."""
    return db.reset(conn)


@app.get("/api/v1/admin/records", tags=["admin"], dependencies=[Depends(require_key)])
def admin_records(limit: int = Query(100, ge=1, le=500), conn=Depends(get_conn)):
    rows = conn.execute("SELECT * FROM party_alternate_name ORDER BY api_seq DESC LIMIT ?", (limit,)).fetchall()
    return {"data": [_record(r) for r in rows]}


@app.get("/api/v1/admin/batches", tags=["admin"], dependencies=[Depends(require_key)])
def admin_batches(limit: int = Query(20, ge=1, le=200), conn=Depends(get_conn)):
    rows = conn.execute("SELECT * FROM upload_batch ORDER BY received_at DESC, rowid DESC LIMIT ?", (limit,)).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["errors"] = json.loads(d["errors"]) if d["errors"] else []
        out.append(d)
    return {"data": out}


@app.get("/api/v1/admin/request-log", tags=["admin"], dependencies=[Depends(require_key)])
def admin_request_log(limit: int = Query(20, ge=1, le=200), conn=Depends(get_conn)):
    rows = conn.execute("SELECT * FROM request_log ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    return {"data": [dict(r) for r in rows]}
