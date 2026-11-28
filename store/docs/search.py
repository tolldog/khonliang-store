"""Current-head lexical discovery. Snippets are previews, not evidence."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from store.docs.retrieve import DocumentResponseError, budget_error, handle, project_scope, wire_size


_SCHEMA = """
CREATE TABLE IF NOT EXISTS doc_search_rows (
    rowid INTEGER PRIMARY KEY,
    version_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    active INTEGER NOT NULL CHECK(active IN (0, 1)),
    heading_path TEXT NOT NULL,
    body TEXT NOT NULL,
    UNIQUE(version_id, ordinal)
)
"""
_CONTENT_SCHEMA = """
CREATE VIEW IF NOT EXISTS doc_search_content AS
SELECT rowid, heading_path, body FROM doc_search_rows WHERE active = 1
"""
_FTS_SCHEMA = """
CREATE VIRTUAL TABLE IF NOT EXISTS doc_fts USING fts5(
    heading_path, body, content='doc_search_content', content_rowid='rowid', tokenize='unicode61'
)
"""


def init_search(conn: sqlite3.Connection) -> None:
    # execute(), not executescript(): the latter commits the publish transaction.
    conn.execute(_SCHEMA)
    conn.execute(_CONTENT_SCHEMA)
    conn.execute(_FTS_SCHEMA)


def deactivate_version(conn: sqlite3.Connection, version_id: str) -> None:
    """Remove live postings without modifying the pinned manifests or blobs."""
    conn.execute(
        """INSERT INTO doc_fts(doc_fts, rowid, heading_path, body)
           SELECT 'delete', rowid, heading_path, body FROM doc_search_rows
           WHERE version_id = ? AND active = 1""",
        (version_id,),
    )
    conn.execute(
        """UPDATE doc_search_rows SET active = 0, heading_path = '', body = ''
           WHERE version_id = ? AND active = 1""",
        (version_id,),
    )


def index_version(conn: sqlite3.Connection, version_id: str, previous_version_id: str | None = None) -> None:
    """Publish FTS rows in the same write transaction as the head change."""
    from store.docs import storage

    init_search(conn)
    if previous_version_id and previous_version_id != version_id:
        deactivate_version(conn, previous_version_id)
    for row in storage.manifest(conn, version_id):
        ordinal = row["ordinal"]
        existing = conn.execute(
            "SELECT rowid, active FROM doc_search_rows WHERE version_id = ? AND ordinal = ?",
            (version_id, ordinal),
        ).fetchone()
        if existing is not None and existing[1]:
            continue
        heading = " / ".join(segment["label"] for segment in row["heading_path"])
        body = storage.read_body(conn, row["body_hash"]).decode("utf-8")
        # The external-content table's active text is used by SQLite snippet().
        # Authoritative text and pinned history remain in verified pack ranges.
        rowid = conn.execute(
            """INSERT INTO doc_search_rows(version_id, ordinal, active, heading_path, body)
               VALUES (?, ?, 1, ?, ?)
               ON CONFLICT(version_id, ordinal) DO UPDATE SET
                   active = 1, heading_path = excluded.heading_path, body = excluded.body
               RETURNING rowid""",
            (version_id, ordinal, heading, body),
        ).fetchone()[0]
        conn.execute("INSERT INTO doc_fts(rowid, heading_path, body) VALUES (?, ?, ?)", (rowid, heading, body))


def _ranked_hits(conn: sqlite3.Connection, query: str, project: str,
                 document_id: str | None, limit: int) -> list[dict[str, Any]]:
    try:
        rows = conn.execute(
            """SELECT d.document_id, v.version_id, s.ordinal, s.heading_path_json, s.body_hash,
                      snippet(doc_fts, -1, '[', ']', '…', 16), d.title
               FROM doc_fts
               JOIN doc_search_rows r ON r.rowid = doc_fts.rowid AND r.active = 1
               JOIN doc_versions v ON v.version_id = r.version_id
               JOIN documents d ON d.document_id = v.document_id AND d.head_version_id = v.version_id
               JOIN doc_sections s ON s.version_id = r.version_id AND s.ordinal = r.ordinal
               WHERE doc_fts MATCH ? AND d.project = ? AND (? IS NULL OR d.document_id = ?)
               ORDER BY bm25(doc_fts, 4.0, 1.0), d.document_id, s.ordinal
               LIMIT ?""",
            (query, project, document_id, document_id, limit),
        )
        return [
            {"handle": handle(doc, version, {
                "ordinal": ordinal, "heading_path": json.loads(path), "body_hash": digest,
            }), **({"snippet": snippet[:320]} if snippet else {}), **({"title": title} if title else {})}
            for doc, version, ordinal, path, digest, snippet, title in rows
        ]
    except sqlite3.OperationalError as exc:
        message = str(exc)
        if (message.startswith(("fts5: syntax error", "no such column:", "no such cursor:"))
                or message in {"unterminated string", "unknown special query"}):
            raise DocumentResponseError("invalid", "invalid FTS5 query") from exc
        raise


def search(conn: sqlite3.Connection, query: str, *, project: str | None = None,
           document_id: str | None = None, limit: int = 10, budget: int = 4000) -> dict[str, Any]:
    if budget < 1:
        raise budget_error()
    if not query.strip() or len(query) > 1024 or "\x00" in query:
        raise DocumentResponseError("invalid", "query must be 1–1024 characters of FTS5 syntax")
    if not 1 <= limit <= 100:
        raise DocumentResponseError("invalid", "limit must be between 1 and 100")
    project = project_scope(conn, project, document_id=document_id)
    if conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'doc_fts'").fetchone() is None:
        hits = []
    else:
        hits = _ranked_hits(conn, query, project, document_id, limit + 1)
    result: dict[str, Any] = {"hits": hits[:limit], "truncated": len(hits) > limit}
    kept = result["hits"]
    if wire_size(result) <= budget:
        return result
    if not kept:
        raise budget_error()
    # Keep ranked handles before optional labels/previews. Measure list
    # entries individually so large ranks don't repeatedly serialize pages.
    bare_hits = [{"handle": hit["handle"]} for hit in kept]
    entries = [wire_size(hit) + (2 if index else 0) for index, hit in enumerate(bare_hits)]
    size = wire_size({"hits": [], "truncated": result["truncated"]}) + sum(entries)
    if size > budget:
        if not result["truncated"]:
            size -= 1  # JSON true is one character shorter than false.
        result["truncated"] = True
        # If it wasn't already truncated, at least one result must go.
        while entries and (size > budget or len(entries) == len(kept)):
            size -= entries.pop()
            bare_hits.pop()
        if not bare_hits:
            raise budget_error()
    result["hits"] = bare_hits
    for bare, hit in zip(bare_hits, kept, strict=False):
        for key in ("snippet", "title"):
            if key in hit:
                extra = wire_size({key: hit[key]})
                if size + extra <= budget:
                    bare[key] = hit[key]
                    size += extra
    return result
