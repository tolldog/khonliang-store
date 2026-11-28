"""Versioned migrations for the Store-owned SQLite database."""

import sqlite3


# Bus wrote UTC "YYYY-MM-DD HH:MM:SS"; Store writes UTC ISO milliseconds.
# Keep the imported field verbatim and index its canonical sorting form.
CREATED_AT_ORDER_KEY = """CASE WHEN length(created_at) = 19
    THEN replace(created_at, ' ', 'T') || '.000Z' ELSE created_at END"""


_LIFECYCLE = (
    "ALTER TABLE artifacts ADD COLUMN last_access_at REAL",
    "ALTER TABLE artifacts ADD COLUMN access_count INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE artifacts ADD COLUMN retention_class TEXT",
    "ALTER TABLE artifacts ADD COLUMN extra TEXT NOT NULL DEFAULT '{}'",
    """CREATE TABLE artifact_holds (
        artifact_id TEXT NOT NULL, holder TEXT NOT NULL, reason TEXT NOT NULL,
        created_at REAL NOT NULL, PRIMARY KEY (artifact_id, holder)
    )""",
    """CREATE TRIGGER artifacts_prevent_held_delete
       BEFORE DELETE ON artifacts
       WHEN EXISTS (SELECT 1 FROM artifact_holds WHERE artifact_id = OLD.id)
       BEGIN SELECT RAISE(ABORT, 'artifact is held'); END""",
    """CREATE TABLE artifact_reservations (
        artifact_id TEXT PRIMARY KEY, kind TEXT NOT NULL, producer TEXT NOT NULL,
        session_id TEXT NOT NULL, expires_at REAL NOT NULL, created_at REAL NOT NULL
    )""",
    """CREATE TABLE store_events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL,
        artifact_id TEXT, action TEXT NOT NULL, reason TEXT NOT NULL,
        actor TEXT NOT NULL, details_json TEXT NOT NULL
    )""",
    "CREATE INDEX idx_reservations_expiry ON artifact_reservations(expires_at, artifact_id)",
    "CREATE INDEX idx_store_events_artifact_action ON store_events(artifact_id, action)",
    "CREATE UNIQUE INDEX idx_store_events_import_nonce ON store_events(reason) WHERE action = 'import_request'",
    "DROP INDEX IF EXISTS idx_artifacts_created",
    f"CREATE INDEX idx_artifacts_created_order ON artifacts ({CREATED_AT_ORDER_KEY})",
    """CREATE INDEX idx_artifacts_distillation_cache ON artifacts (
        json_extract(source_artifacts, '$[0]'),
        json_extract(metadata, '$.mode'),
        json_extract(metadata, '$.purpose'),
        json_extract(metadata, '$.max_chars'),
        json_extract(metadata, '$.distiller_version')
    ) WHERE kind = 'distillation' AND producer = 'bus'
            AND json_valid(metadata) AND json_valid(source_artifacts)""",
)
_IDEMPOTENCY = (
    """CREATE TABLE artifact_idempotency (
        key TEXT PRIMARY KEY, producer TEXT NOT NULL, artifact_id TEXT NOT NULL,
        request_sha256 TEXT NOT NULL, created_at REAL NOT NULL
    )""",
    "CREATE INDEX idx_artifact_idempotency_created_at ON artifact_idempotency(created_at)",
)
_HOLD_LEASES = (
    "ALTER TABLE artifact_holds ADD COLUMN expires_at REAL",
    """CREATE INDEX idx_artifact_holds_expiry ON artifact_holds(expires_at, artifact_id, holder)
       WHERE expires_at IS NOT NULL""",
    "DROP TRIGGER artifacts_prevent_held_delete",
    """CREATE TRIGGER artifacts_prevent_held_delete
       BEFORE DELETE ON artifacts
       WHEN EXISTS (
           SELECT 1 FROM artifact_holds WHERE artifact_id = OLD.id
             AND (expires_at IS NULL OR expires_at > (
                 strftime('%s', 'now') + substr(strftime('%f', 'now'), 3)
             ))
       )
       BEGIN SELECT RAISE(ABORT, 'artifact is held'); END""",
)
_MIGRATIONS = (_LIFECYCLE, _IDEMPOTENCY, _HOLD_LEASES)


def migrate(conn: sqlite3.Connection) -> None:
    """Apply pending Store migrations atomically, including the version bump."""
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        current = conn.execute("PRAGMA user_version").fetchone()[0]
        if current > len(_MIGRATIONS):
            raise sqlite3.DatabaseError("Store database is newer than this Store version")
        for version, statements in enumerate(_MIGRATIONS[current:], current + 1):
            for statement in statements:
                conn.execute(statement)
            conn.execute(f"PRAGMA user_version = {version}")
