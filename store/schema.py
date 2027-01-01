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
_DOCUMENT_STORAGE = (
    "ALTER TABLE artifact_idempotency ADD COLUMN publication_result_json TEXT",
    """CREATE TABLE documents (
        document_id TEXT PRIMARY KEY, project TEXT NOT NULL, owner TEXT NOT NULL,
        title TEXT, source_locator TEXT, media_type TEXT, head_version_id TEXT,
        created_at REAL NOT NULL, updated_at REAL NOT NULL
    )""",
    """CREATE UNIQUE INDEX idx_documents_source ON documents(project, owner, source_locator)
       WHERE source_locator IS NOT NULL""",
    """CREATE TABLE doc_versions (
        version_id TEXT PRIMARY KEY, document_id TEXT NOT NULL REFERENCES documents(document_id),
        tree_hash TEXT NOT NULL, raw_artifact_id TEXT REFERENCES artifacts(id), raw_sha256 TEXT,
        extractor TEXT NOT NULL, extractor_version TEXT NOT NULL, source_locator TEXT, created_at REAL NOT NULL
    )""",
    """CREATE UNIQUE INDEX idx_doc_versions_binding ON doc_versions (
        document_id, tree_hash, coalesce(raw_sha256, ''), extractor, extractor_version, coalesce(source_locator, '')
    )""",
    """CREATE TABLE doc_version_sources (
        version_id TEXT NOT NULL REFERENCES doc_versions(version_id),
        raw_artifact_id TEXT NOT NULL REFERENCES artifacts(id),
        PRIMARY KEY (version_id, raw_artifact_id)
    )""",
    "CREATE INDEX idx_doc_version_sources_raw ON doc_version_sources(raw_artifact_id)",
    """CREATE TABLE blobs (
        body_hash TEXT PRIMARY KEY, size INTEGER NOT NULL CHECK (size >= 0), codec TEXT NOT NULL
    )""",
    """CREATE TABLE doc_sections (
        version_id TEXT NOT NULL REFERENCES doc_versions(version_id), ordinal INTEGER NOT NULL,
        parent_ordinal INTEGER, level INTEGER NOT NULL, heading TEXT, heading_path_json TEXT NOT NULL,
        sibling_ordinal INTEGER NOT NULL, body_hash TEXT NOT NULL REFERENCES blobs(body_hash),
        subtree_hash TEXT NOT NULL, body_bytes INTEGER NOT NULL, subtree_bytes INTEGER NOT NULL,
        PRIMARY KEY (version_id, ordinal)
    )""",
    """CREATE TABLE packs (
        pack_key TEXT PRIMARY KEY, tier TEXT NOT NULL, path_or_uri TEXT NOT NULL,
        size INTEGER NOT NULL CHECK (size >= 0), footer_offset INTEGER NOT NULL CHECK (footer_offset >= 0),
        created_at REAL NOT NULL
    )""",
    """CREATE TABLE blob_locations (
        body_hash TEXT NOT NULL REFERENCES blobs(body_hash), tier TEXT NOT NULL,
        pack_key TEXT NOT NULL REFERENCES packs(pack_key), offset INTEGER NOT NULL CHECK (offset >= 0),
        length INTEGER NOT NULL CHECK (length >= 0), PRIMARY KEY (body_hash, tier)
    )""",
    "CREATE INDEX idx_blob_locations_pack ON blob_locations(pack_key)",
    """CREATE TABLE legacy_doc_ids (
        project TEXT NOT NULL, owner TEXT NOT NULL, id_kind TEXT NOT NULL, legacy_id TEXT NOT NULL,
        document_id TEXT NOT NULL REFERENCES documents(document_id),
        version_id TEXT NOT NULL REFERENCES doc_versions(version_id),
        PRIMARY KEY (project, owner, id_kind, legacy_id)
    )""",
    """CREATE TABLE doc_version_holds (
        version_id TEXT NOT NULL REFERENCES doc_versions(version_id),
        holder TEXT NOT NULL, reason TEXT NOT NULL, created_at REAL NOT NULL,
        PRIMARY KEY (version_id, holder)
    )""",
    """CREATE TRIGGER doc_versions_prevent_referenced_delete
       BEFORE DELETE ON doc_versions WHEN
           EXISTS (SELECT 1 FROM documents
                   WHERE document_id = OLD.document_id AND head_version_id = OLD.version_id)
           OR EXISTS (SELECT 1 FROM doc_version_holds WHERE version_id = OLD.version_id)
       BEGIN SELECT RAISE(ABORT, 'document version is held'); END""",
    """CREATE TRIGGER doc_versions_protect_raw_hold
       BEFORE DELETE ON artifact_holds WHEN EXISTS (
           SELECT 1 FROM doc_version_sources JOIN doc_versions USING (version_id)
           WHERE doc_version_sources.raw_artifact_id = OLD.artifact_id
           AND OLD.holder = 'store:doc-version:' || version_id
       )
       BEGIN SELECT RAISE(ABORT, 'artifact is held by a document version'); END""",
    """CREATE TRIGGER doc_versions_release_raw_hold
       AFTER DELETE ON doc_versions
       BEGIN
           DELETE FROM artifact_holds WHERE holder = 'store:doc-version:' || OLD.version_id
               AND artifact_id IN (SELECT raw_artifact_id FROM doc_version_sources WHERE version_id = OLD.version_id);
           DELETE FROM doc_version_sources WHERE version_id = OLD.version_id;
       END""",
)
_BLOB_MEDIA = (
    "ALTER TABLE blobs ADD COLUMN media_json TEXT",
    "ALTER TABLE blobs ADD COLUMN sensitivity TEXT CHECK(sensitivity IN ('public', 'private'))",
    "ALTER TABLE blobs ADD COLUMN orphaned_at REAL",
    """CREATE UNIQUE INDEX idx_blobs_public_id ON blobs(substr(body_hash, 1, 24))
       WHERE media_json IS NOT NULL""",
    "CREATE INDEX idx_blobs_orphans ON blobs(orphaned_at) WHERE orphaned_at IS NOT NULL",
    """CREATE TABLE blob_registrations (
        document_id TEXT PRIMARY KEY REFERENCES documents(document_id),
        body_hash TEXT NOT NULL REFERENCES blobs(body_hash),
        kind TEXT NOT NULL CHECK(kind IN ('scan', 'pdf', 'map', 'photo', 'render')),
        sensitivity TEXT NOT NULL CHECK(sensitivity IN ('public', 'private')),
        source_json TEXT NOT NULL, metadata_json TEXT NOT NULL
    )""",
    "CREATE INDEX idx_blob_registrations_body ON blob_registrations(body_hash, document_id)",
    """CREATE TABLE blob_page_hashes (
        body_hash TEXT NOT NULL REFERENCES blobs(body_hash),
        page INTEGER NOT NULL CHECK(page > 0), dhash TEXT NOT NULL,
        PRIMARY KEY(body_hash, page)
    )""",
    # Probe the exact and one-bit neighbors of each 16-bit band. A
    # distance <= 6 necessarily differs by <= 1 bit in at least one band.
    *(f"CREATE INDEX idx_blob_page_hash_band_{start} ON blob_page_hashes(substr(dhash, {start}, 4))"
      for start in (1, 5, 9, 13)),
    "ALTER TABLE doc_versions ADD COLUMN extraction_model TEXT",
    "ALTER TABLE doc_versions ADD COLUMN extraction_selected_at REAL",
    """CREATE INDEX idx_doc_extraction_selected
       ON doc_versions(document_id, raw_sha256, extractor, extractor_version, extraction_selected_at DESC)
       WHERE extraction_selected_at IS NOT NULL""",
    "ALTER TABLE doc_sections ADD COLUMN page_metadata_json TEXT",
    "CREATE INDEX idx_doc_sections_body ON doc_sections(body_hash)",
)
_TYPED_DISTILL = (
    """CREATE INDEX idx_typed_distill_cache ON artifacts(json_extract(metadata, '$.cache_key'))
       WHERE kind = 'distillation' AND producer = 'store-typed' AND json_valid(metadata)""",
    """CREATE TABLE distill_fields (
        rowid INTEGER PRIMARY KEY, artifact_id TEXT NOT NULL REFERENCES artifacts(id),
        document_id TEXT, version_id TEXT, page INTEGER NOT NULL, profile TEXT NOT NULL,
        path TEXT NOT NULL, value TEXT NOT NULL, value_json TEXT NOT NULL,
        span_start INTEGER NOT NULL, span_end INTEGER NOT NULL
    )""",
    "CREATE INDEX idx_distill_fields_artifact ON distill_fields(artifact_id)",
    "CREATE INDEX idx_distill_fields_path ON distill_fields(path, profile)",
    """CREATE VIRTUAL TABLE distill_fts USING fts5(
        path, value, content='distill_fields', content_rowid='rowid', tokenize='unicode61'
    )""",
    """CREATE TRIGGER distill_fields_insert AFTER INSERT ON distill_fields BEGIN
        INSERT INTO distill_fts(rowid, path, value) VALUES(NEW.rowid, NEW.path, NEW.value);
    END""",
    """CREATE TRIGGER distill_fields_delete AFTER DELETE ON distill_fields BEGIN
        INSERT INTO distill_fts(distill_fts, rowid, path, value) VALUES('delete', OLD.rowid, OLD.path, OLD.value);
    END""",
    """CREATE TRIGGER distill_artifacts_delete BEFORE DELETE ON artifacts BEGIN
        DELETE FROM distill_fields WHERE artifact_id = OLD.id;
    END""",
    """CREATE TABLE distill_classifications (
        cache_key TEXT PRIMARY KEY, profile TEXT NOT NULL, confidence REAL NOT NULL
    )""",
    """CREATE TABLE distill_jobs (
        job_id TEXT PRIMARY KEY, profile TEXT NOT NULL, model TEXT NOT NULL, created_at REAL NOT NULL
    )""",
    """CREATE TABLE distill_job_items (
        job_id TEXT NOT NULL REFERENCES distill_jobs(job_id), item INTEGER NOT NULL, source_json TEXT NOT NULL,
        started_at REAL, retry_at REAL NOT NULL DEFAULT 0, retry_count INTEGER NOT NULL DEFAULT 0,
        artifact_id TEXT, error_json TEXT, PRIMARY KEY(job_id, item)
    )""",
    """CREATE INDEX idx_distill_job_items_pending ON distill_job_items(retry_at, job_id, item)
       WHERE artifact_id IS NULL AND error_json IS NULL""",
)


def artifact_source_blob_sql(column: str) -> str:
    """JSON expression for Store SQL, including safe reads of legacy rows."""
    return f"CASE WHEN json_valid({column}) THEN json_extract({column}, '$.source_blob') END"


_SOURCE_BLOB = artifact_source_blob_sql("metadata")
_DERIVED_BLOB_DOCUMENTS = (
    f"""CREATE INDEX idx_artifacts_source_blob ON artifacts(({_SOURCE_BLOB}))
        WHERE ({_SOURCE_BLOB}) IS NOT NULL""",
)
_DISTILL_NORMALIZATION = (
    "ALTER TABLE distill_fields ADD COLUMN normalization_json TEXT",
    "ALTER TABLE distill_fields ADD COLUMN normalized_number REAL",
    "ALTER TABLE distill_fields ADD COLUMN normalized_date_start TEXT",
    "ALTER TABLE distill_fields ADD COLUMN normalized_date_end TEXT",
    """CREATE INDEX idx_distill_fields_number ON distill_fields(path, normalized_number)
       WHERE normalized_number IS NOT NULL""",
    """CREATE INDEX idx_distill_fields_date ON distill_fields(path, normalized_date_start, normalized_date_end)
       WHERE normalized_date_start IS NOT NULL""",
)
_REVIEW = (
    """CREATE TABLE review_items (
        item_id TEXT PRIMARY KEY, owner_agent TEXT NOT NULL, kind TEXT NOT NULL,
        confidence REAL NOT NULL CHECK(confidence BETWEEN 0 AND 1), status TEXT NOT NULL,
        version INTEGER NOT NULL CHECK(version > 0), payload_json TEXT NOT NULL
    )""",
    """CREATE TABLE review_verdicts (
        seq INTEGER PRIMARY KEY, verdict_id TEXT NOT NULL UNIQUE,
        item_id TEXT NOT NULL REFERENCES review_items(item_id), reviewer TEXT NOT NULL,
        kind TEXT NOT NULL, band TEXT NOT NULL, action TEXT NOT NULL,
        decided_at REAL NOT NULL, previous_json TEXT NOT NULL, edited_json TEXT NOT NULL,
        note TEXT NOT NULL
    )""",
    """CREATE TRIGGER review_verdicts_no_update BEFORE UPDATE ON review_verdicts
       BEGIN SELECT RAISE(ABORT, 'review verdicts are immutable'); END""",
    """CREATE TRIGGER review_verdicts_no_delete BEFORE DELETE ON review_verdicts
       BEGIN SELECT RAISE(ABORT, 'review verdicts are immutable'); END""",
    "CREATE INDEX idx_review_verdicts_item ON review_verdicts(item_id, seq DESC)",
    "CREATE INDEX idx_review_verdicts_reviewer ON review_verdicts(reviewer, seq DESC)",
    """CREATE TABLE review_delivery (
        seq INTEGER PRIMARY KEY REFERENCES review_verdicts(seq),
        attempted INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL,
        delivered_at REAL, last_error TEXT, error_message TEXT
    )""",
    """CREATE INDEX idx_review_delivery_pending ON review_delivery(next_attempt, seq)
       WHERE delivered_at IS NULL AND last_error IS NOT 'stale' AND last_error IS NOT 'permanent'""",
)
_BLOB_SENSITIVITY = (
    """CREATE TABLE blob_sensitivity_ledger (
        id INTEGER PRIMARY KEY, blob_id TEXT NOT NULL, document_id TEXT NOT NULL, project TEXT NOT NULL,
        principal TEXT, origin TEXT NOT NULL, changed_at REAL NOT NULL,
        old_sensitivity TEXT NOT NULL, new_sensitivity TEXT NOT NULL, reason TEXT NOT NULL
    )""",
    """CREATE TRIGGER blob_sensitivity_ledger_no_update BEFORE UPDATE ON blob_sensitivity_ledger
       BEGIN SELECT RAISE(ABORT, 'blob sensitivity ledger is append-only'); END""",
    """CREATE TRIGGER blob_sensitivity_ledger_no_delete BEFORE DELETE ON blob_sensitivity_ledger
       BEGIN SELECT RAISE(ABORT, 'blob sensitivity ledger is append-only'); END""",
    """CREATE TABLE retired_blob_sensitivity (
        body_hash TEXT PRIMARY KEY, sensitivity TEXT NOT NULL
    )""",
    """CREATE INDEX idx_retired_blob_id ON retired_blob_sensitivity(substr(body_hash, 1, 24))""",
    """CREATE TABLE blob_document_provenance (
        document_id TEXT PRIMARY KEY, body_hash TEXT NOT NULL
    )""",
    """INSERT INTO blob_document_provenance SELECT document_id, body_hash FROM blob_registrations""",
    """CREATE TRIGGER remember_blob_document AFTER INSERT ON blob_registrations BEGIN
        INSERT INTO blob_document_provenance VALUES (NEW.document_id, NEW.body_hash);
    END""",
    """UPDATE blobs SET sensitivity = CASE WHEN EXISTS (
        SELECT 1 FROM blob_registrations r WHERE r.body_hash = blobs.body_hash AND r.sensitivity = 'private'
    ) THEN 'private' ELSE 'public' END
    WHERE EXISTS (SELECT 1 FROM blob_registrations r WHERE r.body_hash = blobs.body_hash)""",
)

_MIGRATIONS = (
    _LIFECYCLE, _IDEMPOTENCY, _HOLD_LEASES, _DOCUMENT_STORAGE, _BLOB_MEDIA, _TYPED_DISTILL,
    _DERIVED_BLOB_DOCUMENTS, _DISTILL_NORMALIZATION, _REVIEW, _BLOB_SENSITIVITY,
)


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
