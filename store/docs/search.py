"""Current-head lexical discovery. Snippets are previews, not evidence."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
from typing import Any

from store.docs.fuzzy import FuzzyQuery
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


def index_version(conn: sqlite3.Connection, version_id: str, previous_version_id: str | None = None,
                  *, equivalent_version_id: str | None = None) -> None:
    """Publish FTS rows in the same write transaction as the head change."""
    from store.docs import storage

    init_search(conn)
    if previous_version_id and previous_version_id != version_id:
        deactivate_version(conn, previous_version_id)
    if equivalent_version_id and equivalent_version_id != version_id and conn.execute(
        "SELECT 1 FROM doc_search_rows WHERE version_id = ? AND active = 1 LIMIT 1", (equivalent_version_id,),
    ).fetchone():
        # A sibling registration shares the exact manifest. Reuse the live
        # indexed text instead of rereading and verifying the same pack spans.
        conn.execute(
            """INSERT INTO doc_search_rows(version_id, ordinal, active, heading_path, body)
               SELECT ?, ordinal, 1, heading_path, body FROM doc_search_rows WHERE version_id = ? AND active = 1
               ON CONFLICT(version_id, ordinal) DO UPDATE SET
                   active = 1, heading_path = excluded.heading_path, body = excluded.body""",
            (version_id, equivalent_version_id),
        )
        conn.execute(
            """INSERT INTO doc_fts(rowid, heading_path, body)
               SELECT rowid, heading_path, body FROM doc_search_rows WHERE version_id = ? AND active = 1""",
            (version_id,),
        )
        return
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


def _fts_error(exc: sqlite3.OperationalError) -> None:
    message = str(exc)
    if (message.startswith(("fts5: syntax error", "no such column:", "no such cursor:"))
            or message in {"unterminated string", "unknown special query"}):
        raise DocumentResponseError("invalid", "invalid FTS5 query") from exc


def _query_rows(conn, columns, joins, where, args, order, limit, offset=0, *,
                snippet: bool = False, plan: FuzzyQuery | None = None):
    """Yield top rows and optional OCR match information, without scoring raw text in Python."""
    preview = ", snippet(doc_fts, -1, '[', ']', '…', 16)" if snippet or plan is not None else ""
    try:
        if plan is None:
            rows = conn.execute(
                f"SELECT {columns}{preview} FROM {joins} {where} ORDER BY {order} LIMIT ? OFFSET ?",
                (*args, limit, offset),
            )
            for row in rows:
                yield row, {}
            return

        # Count matching term groups from FTS postings. Long sections and
        # scattered terms are ranked correctly without loading their text.
        score = " + ".join(["(doc_fts.rowid IN (SELECT rowid FROM doc_fts WHERE doc_fts MATCH ?))"]
                           * len(plan.groups))
        marker = secrets.token_hex(12)
        start, end = f"\x1f{marker}", f"\x1e{marker}"
        openings = re.compile(re.escape(start) + "(.+?)" + re.escape(end))
        rows = conn.execute(
            f"""WITH ranked AS MATERIALIZED (
                    SELECT {columns}, doc_fts.rowid AS match_rowid, d.document_id AS sort_document,
                           s.ordinal AS sort_ordinal, bm25(doc_fts, 4.0, 1.0) AS relevance,
                           {score} AS coverage, {score} AS exact_count
                    FROM {joins} {where}
                    ORDER BY coverage DESC, exact_count DESC, relevance, sort_document, sort_ordinal
                    LIMIT ? OFFSET ?
                )
                SELECT ranked.*, highlight(doc_fts, 0, ?, ?), highlight(doc_fts, 1, ?, ?){preview}
                FROM ranked CROSS JOIN doc_fts ON doc_fts.rowid = ranked.match_rowid
                WHERE doc_fts MATCH ?
                ORDER BY coverage DESC, exact_count DESC, relevance, sort_document, sort_ordinal""",
            (*plan.groups, *plan.exact, *args, limit, offset, start, end, start, end, plan.match),
        )
        for *fields, _, _, _, _, coverage, exact, heading, body, excerpt in rows:
            yield (*fields, excerpt), plan.describe(heading, body, openings=openings, coverage=coverage, exact=exact)
    except sqlite3.OperationalError as exc:
        _fts_error(exc)
        raise


def search_blobs(
    conn: sqlite3.Connection, *, query: str | None = None, project: str | None = None,
    kind: str | None = None, sensitivity: str | None = None, mime: str | None = None,
    metadata: dict | None = None, limit: int = 20, cursor: str | None = None, fuzzy: bool = False,
) -> dict[str, Any]:
    """Discover registrations or rank matching head pages, with filter-bound pagination."""
    if query is not None and (
        not isinstance(query, str) or not query.strip() or len(query) > 1024 or "\x00" in query
    ):
        raise DocumentResponseError("invalid", "query must be 1–1024 characters of FTS5 syntax")
    if type(fuzzy) is not bool:
        raise DocumentResponseError("invalid", "fuzzy must be a boolean")
    plan = FuzzyQuery.parse(query) if fuzzy and query is not None else None
    if type(limit) is not int or not 1 <= limit <= 100:
        raise DocumentResponseError("invalid", "limit must be between 1 and 100")
    for value in (project, kind, sensitivity, mime):
        if value is not None and (not isinstance(value, str) or not value.strip() or len(value) > 1024):
            raise DocumentResponseError("invalid", "filters must be nonempty strings of at most 1024 characters")
    if metadata is not None and not isinstance(metadata, dict):
        raise DocumentResponseError("invalid", "metadata must be an object")
    metadata_json = json.dumps(metadata or {}, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if len(metadata_json) > 32768:
        raise DocumentResponseError("invalid", "metadata filter is too large")
    scope = json.dumps([query, project, kind, sensitivity, mime, metadata_json, *([True] if plan else [])])
    prefix = "blobs:" + hashlib.sha256(scope.encode()).hexdigest()[:24] + ":"
    offset = 0
    if cursor is not None:
        if not isinstance(cursor, str) or not cursor.startswith(prefix):
            raise DocumentResponseError("invalid", "cursor does not match this blob search")
        suffix = cursor[len(prefix):]
        if not suffix.isascii() or not suffix.isdecimal() or len(suffix) > 18:
            raise DocumentResponseError("invalid", "invalid blob search cursor")
        offset = int(suffix)

    columns = "r.body_hash, d.document_id, d.title, r.kind"
    joins = """blob_registrations r JOIN documents d USING(document_id) JOIN blobs b USING(body_hash)"""

    def filters(document, registration):
        clauses, args = [], []
        for column, value in ((f"{document}.project", project), (f"{registration}.kind", kind),
                              ("b.sensitivity", sensitivity), (f"{document}.media_type", mime)):
            if value is not None:
                clauses.append(f"{column} = ?")
                args.append(value)
        if metadata:
            clauses.append(f"""NOT EXISTS (
                SELECT 1 FROM json_each(?) wanted WHERE NOT EXISTS (
                    SELECT 1 FROM json_each({registration}.metadata_json) stored
                    WHERE stored.key = wanted.key AND stored.type = wanted.type AND stored.value IS wanted.value))""")
            # Use unescaped Unicode like stored metadata, including nested objects.
            args.append(json.dumps(metadata, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False))
        return clauses, args

    clauses, args = filters("d", "r")

    order = "d.document_id"
    if query is not None:
        if conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'doc_fts'").fetchone() is None:
            return {"hits": [], "truncated": False}
        columns += ", d.head_version_id, s.heading"
        if project is None:
            columns += ", (SELECT count(*) FROM blob_registrations total WHERE total.body_hash = r.body_hash)"
        joins += """
            JOIN doc_versions v ON v.version_id = d.head_version_id AND v.raw_sha256 = r.body_hash
            JOIN doc_sections s ON s.version_id = v.version_id AND s.page_metadata_json IS NOT NULL
            JOIN doc_search_rows sr ON sr.version_id = s.version_id AND sr.ordinal = s.ordinal AND sr.active = 1
            JOIN doc_fts ON doc_fts.rowid = sr.rowid"""
        expression = plan.match if plan else query
        clauses.append("doc_fts MATCH ?")
        args.append(expression)
        # Choose the oldest matching registration for each raw page before
        # sorting or paginating. Matching the sibling's posting also handles
        # divergent heads in stores that have not completed the backfill yet.
        sibling_clauses, sibling_args = filters("sd", "rr")
        sibling_filters = "".join(f" AND {clause}" for clause in sibling_clauses)
        clauses.append(f"""r.document_id = (
            SELECT rr.document_id FROM blob_registrations rr JOIN documents sd USING(document_id)
            JOIN doc_versions sv ON sv.version_id = sd.head_version_id AND sv.raw_sha256 = rr.body_hash
            JOIN doc_sections ss ON ss.version_id = sv.version_id AND ss.heading = s.heading
                                AND ss.page_metadata_json IS NOT NULL
            JOIN doc_search_rows si ON si.version_id = ss.version_id AND si.ordinal = ss.ordinal AND si.active = 1
            WHERE rr.body_hash = r.body_hash AND si.rowid IN (SELECT rowid FROM doc_fts WHERE doc_fts MATCH ?)
            {sibling_filters} ORDER BY sd.created_at, sd.rowid LIMIT 1)""")
        args.extend((expression, *sibling_args))
        order = "bm25(doc_fts, 4.0, 1.0), d.document_id, s.ordinal"
    where = "WHERE " + " AND ".join(clauses) if clauses else ""
    hits = []
    rows = _query_rows(conn, columns, joins, where, args, order, limit + 1, offset,
                       snippet=query is not None, plan=plan)
    for (digest, doc, title, blob_kind, *match), description in rows:
        hit = {"blob_id": f"blob_{digest[:24]}", "document_id": doc, "title": title, "kind": blob_kind,
               **description}
        if match:
            version, heading, *extra, snippet = match
            hit.update(version_id=version, page=int(heading.removeprefix("Page ")))
            if extra:
                hit["registrations"] = extra[0]
            if snippet:
                hit["snippet"] = snippet[:320]
        hits.append(hit)
    result = {"hits": hits[:limit], "truncated": len(hits) > limit}
    if result["truncated"]:
        result["next_cursor"] = prefix + str(offset + limit)
    return result


def _ranked_hits(conn: sqlite3.Connection, query: str, project: str,
                 document_id: str | None, limit: int, *, plan: FuzzyQuery | None) -> list[dict[str, Any]]:
    rows = _query_rows(
        conn, "d.document_id, v.version_id, s.ordinal, s.heading_path_json, s.body_hash, d.title",
        """doc_fts
           JOIN doc_search_rows r ON r.rowid = doc_fts.rowid AND r.active = 1
           JOIN doc_versions v ON v.version_id = r.version_id
           JOIN documents d ON d.document_id = v.document_id AND d.head_version_id = v.version_id
           JOIN doc_sections s ON s.version_id = r.version_id AND s.ordinal = r.ordinal""",
        "WHERE doc_fts MATCH ? AND d.project = ? AND (? IS NULL OR d.document_id = ?)",
        (plan.match if plan else query, project, document_id, document_id),
        "bm25(doc_fts, 4.0, 1.0), d.document_id, s.ordinal", limit, snippet=True, plan=plan,
    )
    return [
        {"handle": handle(doc, version, {
            "ordinal": ordinal, "heading_path": json.loads(path), "body_hash": digest,
        }), **({"snippet": snippet[:320]} if snippet else {}), **({"title": title} if title else {}), **description}
        for (doc, version, ordinal, path, digest, title, snippet), description in rows
    ]


def search(conn: sqlite3.Connection, query: str, *, project: str | None = None,
           document_id: str | None = None, limit: int = 10, budget: int = 4000, fuzzy: bool = False) -> dict[str, Any]:
    if budget < 1:
        raise budget_error()
    if not query.strip() or len(query) > 1024 or "\x00" in query:
        raise DocumentResponseError("invalid", "query must be 1–1024 characters of FTS5 syntax")
    if not 1 <= limit <= 100:
        raise DocumentResponseError("invalid", "limit must be between 1 and 100")
    if type(fuzzy) is not bool:
        raise DocumentResponseError("invalid", "fuzzy must be a boolean")
    plan = FuzzyQuery.parse(query) if fuzzy else None
    project = project_scope(conn, project, document_id=document_id)
    if conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'doc_fts'").fetchone() is None:
        hits = []
    else:
        hits = _ranked_hits(conn, query, project, document_id, limit + 1, plan=plan)
    result: dict[str, Any] = {"hits": hits[:limit], "truncated": len(hits) > limit}
    kept = result["hits"]
    if wire_size(result) <= budget:
        return result
    if not kept:
        raise budget_error()
    # Keep ranked handles before optional labels/previews. Measure list
    # entries individually so large ranks don't repeatedly serialize pages.
    required = ("handle", "match", "matched_terms") if plan else ("handle",)
    bare_hits = [{key: hit[key] for key in required} for hit in kept]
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
