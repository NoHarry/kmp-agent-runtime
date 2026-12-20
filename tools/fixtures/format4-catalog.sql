-- Legacy Format 4 (user_version = 2) SQLite catalog DDL kept as a self-contained test fixture
-- for backward-compatible forensic log tools in tools/ (session_log.py, session_cache.py, session_latency.py, harness_metrics.py).
CREATE TABLE logs (log INTEGER PRIMARY KEY AUTOINCREMENT, thread TEXT UNIQUE, created INTEGER NOT NULL, deleting INTEGER NOT NULL DEFAULT 0);
CREATE TABLE records (id INTEGER PRIMARY KEY, t INTEGER NOT NULL, type TEXT NOT NULL, span TEXT, turn TEXT, cause TEXT, ign INTEGER NOT NULL, data TEXT NOT NULL);
CREATE TABLE blob_objects (sha256 BLOB PRIMARY KEY, bytes INTEGER NOT NULL, generation INTEGER NOT NULL, storage_format INTEGER NOT NULL, created INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE blob_refs (log INTEGER NOT NULL, sha256 BLOB NOT NULL, PRIMARY KEY (log, sha256)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_blob_refs_sha ON blob_refs (sha256, log);
CREATE TABLE blob_gc (sha256 BLOB NOT NULL, generation INTEGER NOT NULL, queued_at INTEGER NOT NULL, PRIMARY KEY (sha256, generation)) WITHOUT ROWID;
CREATE TABLE snapshots (log INTEGER NOT NULL, projection TEXT NOT NULL, part INTEGER NOT NULL, version INTEGER NOT NULL, seq INTEGER NOT NULL, from_seq INTEGER NOT NULL, state BLOB NOT NULL, PRIMARY KEY (log, projection, part)) WITHOUT ROWID;
CREATE TABLE indexes (name TEXT NOT NULL, log INTEGER NOT NULL, seq INTEGER NOT NULL, state BLOB NOT NULL, PRIMARY KEY (name, log)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
