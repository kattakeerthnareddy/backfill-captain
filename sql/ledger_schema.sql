-- GENERATED reference copy of the ledger schema in bfc/ledger.py
-- (the Python constant is the source of truth; a test keeps this in sync).
CREATE TABLE IF NOT EXISTS chunks (
    chunk_id TEXT PRIMARY KEY,
    job TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    lease_until REAL,
    worker TEXT,
    last_error TEXT,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_chunks_job_state ON chunks (job, state);
CREATE TABLE IF NOT EXISTS window_leases (
    job TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    holder TEXT NOT NULL,
    lease_until REAL NOT NULL,
    PRIMARY KEY (job, window_start, window_end)
);
