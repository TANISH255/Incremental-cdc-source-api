CREATE TABLE IF NOT EXISTS party_alternate_name (
    alternate_name_id TEXT PRIMARY KEY,
    party_id TEXT,
    alternate_name_type TEXT,
    full_name TEXT,
    first_name TEXT,
    middle_name TEXT,
    last_name TEXT,
    record_status TEXT,
    status_reason TEXT,
    effective_start_date TEXT,
    effective_end_date TEXT,
    is_deleted_flag TEXT NOT NULL CHECK (is_deleted_flag IN ('Y', 'N')),
    edf_record_hash_key TEXT,
    edf_pipeline_name TEXT,
    edf_created_by TEXT,
    edf_created_timestamp TEXT,
    edf_last_updated_by TEXT,
    edf_last_updated_timestamp TEXT,
    api_seq INTEGER NOT NULL UNIQUE,
    api_row_checksum TEXT NOT NULL,
    api_ingested_at TEXT NOT NULL,
    api_batch_id TEXT NOT NULL,
    api_change_type TEXT NOT NULL CHECK (api_change_type IN ('INSERT', 'UPDATE'))
);

CREATE INDEX IF NOT EXISTS idx_party_alternate_name_api_seq
    ON party_alternate_name (api_seq);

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
