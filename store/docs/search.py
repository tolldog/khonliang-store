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
from store.schema import artifact_source_blob_sql
from store.sensitivity import private_source_sql, private_view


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
                snippet: bool = False, plan: FuzzyQuery | None = None, blob_hits: bool = False):
    """Yield top rows and optional OCR match information, without scoring raw text in Python."""
    preview = ", substr(snippet(doc_fts, -1, '[', ']', '…', 16), 1, 320)" if snippet or plan is not None else ""
    try:
        if plan is None and not blob_hits:
            rows = conn.execute(
                f"SELECT {columns}{preview} FROM {joins} {where} ORDER BY {order} LIMIT ? OFFSET ?",
                (*args, limit, offset),
            )
            for row in rows:
                yield row, {}
            return

        match_order = "relevance, sort_document, sort_ordinal"
        projections = """doc_fts.rowid AS match_rowid, d.document_id AS sort_document,
                         s.ordinal AS sort_ordinal, bm25(doc_fts, 4.0, 1.0) AS relevance"""
        if blob_hits:
            match_order += ", body_hash"
            projections += """, rd.created_at AS registration_time, rd.rowid AS registration_order,
                                  a.rowid AS derived_order"""
            strengths = "coverage DESC, exact_count DESC, " if plan is not None else ""
            # Separate the OCR page and derived document namespaces. For a
            # derived document keep its highest-ranked matching section.
            representatives = f""", representatives AS (
                SELECT matches.*, row_number() OVER (
                    PARTITION BY body_hash, derived_kind IS NOT NULL,
                                 CASE WHEN derived_kind IS NULL THEN heading ELSE document_id END
                    ORDER BY registration_time, registration_order, {strengths}relevance, sort_ordinal, derived_order DESC
                ) AS hit_rank FROM matches
            )"""
            qualifying = "representatives WHERE hit_rank = 1"
        else:
            representatives = ""
            qualifying = "matches"
        if plan is None:
            rows = conn.execute(
                f"""WITH matches AS MATERIALIZED (
                    SELECT {columns}{preview}, {projections} FROM {joins} {where}
                ){representatives}
                SELECT * FROM {qualifying} ORDER BY {match_order} LIMIT ? OFFSET ?""",
                (*args, limit, offset),
            )
            for row in rows:
                yield row[:-8], {}
            return

        # Count matching term groups from FTS postings. Long sections and
        # scattered terms are ranked correctly without loading their text.
        score = " + ".join(["(doc_fts.rowid IN (SELECT rowid FROM doc_fts WHERE doc_fts MATCH ?))"]
                           * len(plan.groups))
        match_order = "coverage DESC, exact_count DESC, " + match_order
        marker = secrets.token_hex(12)
        start, end = f"\x1f{marker}", f"\x1e{marker}"
        openings = re.compile(re.escape(start) + "(.+?)" + re.escape(end))
        materialize = "MATERIALIZED " if blob_hits else ""
        blob_tiebreak = ", ranked.body_hash" if blob_hits else ""
        rows = conn.execute(
            f"""WITH matches AS {materialize}(
                    SELECT {columns}, {projections}, {score} AS coverage, {score} AS exact_count
                    FROM {joins} {where}
                ){representatives}, ranked AS MATERIALIZED (
                    SELECT * FROM {qualifying} ORDER BY {match_order} LIMIT ? OFFSET ?
                )
                SELECT ranked.*, ranked.coverage, ranked.exact_count,
                       highlight(doc_fts, 0, ?, ?), highlight(doc_fts, 1, ?, ?){preview}
                FROM ranked CROSS JOIN doc_fts ON doc_fts.rowid = ranked.match_rowid
                WHERE doc_fts MATCH ?
                ORDER BY ranked.coverage DESC, ranked.exact_count DESC, ranked.relevance,
                         ranked.sort_document, ranked.sort_ordinal{blob_tiebreak}""",
            (*plan.groups, *plan.exact, *args, limit, offset, start, end, start, end, plan.match),
        )
        # Only the paginated rowids are re-matched for spelling highlights.
        trailing = 15 if blob_hits else 11
        for row in rows:
            coverage, exact, heading, body, excerpt = row[-5:]
            yield (*row[:-trailing], excerpt), plan.describe(heading, body, openings=openings,
                                                            coverage=coverage, exact=exact)
    except sqlite3.OperationalError as exc:
        _fts_error(exc)
        raise


def search_blobs(
    conn: sqlite3.Connection, *, query: str | None = None, project: str | None = None,
    kind: str | None = None, sensitivity: str | None = None, mime: str | None = None,
    metadata: dict | None = None, limit: int = 20, cursor: str | None = None, fuzzy: bool = False,
    allow_private: bool = True,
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
    omit_private = not allow_private and (query is not None or bool(metadata))
    scope_parts = [query, project, kind, sensitivity, mime, metadata_json]
    if plan:
        scope_parts.append(True)
    if omit_private:
        scope_parts.append("public-only")
    scope = json.dumps(scope_parts)
    prefix = "blobs:" + hashlib.sha256(scope.encode()).hexdigest()[:24] + ":"
    offset = 0
    if cursor is not None:
        if not isinstance(cursor, str) or not cursor.startswith(prefix):
            raise DocumentResponseError("invalid", "cursor does not match this blob search")
        suffix = cursor[len(prefix):]
        if not suffix.isascii() or not suffix.isdecimal() or len(suffix) > 18:
            raise DocumentResponseError("invalid", "invalid blob search cursor")
        offset = int(suffix)

    joins = """blob_registrations r JOIN documents rd USING(document_id) JOIN blobs b USING(body_hash)"""

    clauses, args = [], []
    if omit_private:
        clauses.append("b.sensitivity = 'public'")
    for column, value in (("rd.project", project), ("r.kind", kind), ("b.sensitivity", sensitivity), ("rd.media_type", mime)):
        if value is not None:
            clauses.append(f"{column} = ?")
            args.append(value)
    if metadata:
        clauses.append("""NOT EXISTS (
            SELECT 1 FROM json_each(?) wanted WHERE NOT EXISTS (
                SELECT 1 FROM json_each(r.metadata_json) stored
                WHERE stored.key = wanted.key AND stored.type = wanted.type AND stored.value IS wanted.value))""")
        # Use unescaped Unicode like stored metadata, including nested objects.
        args.append(json.dumps(metadata, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False))

    order = "rd.document_id"
    columns = "b.body_hash, rd.document_id, rd.title, r.kind, b.sensitivity"
    if query is not None:
        if conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'doc_fts'").fetchone() is None:
            return {"hits": [], "truncated": False}
        source = artifact_source_blob_sql("a.metadata")
        columns = """b.body_hash, d.document_id, d.title, r.kind, b.sensitivity, v.version_id, s.heading, a.kind AS derived_kind,
                     CASE WHEN json_valid(a.metadata) THEN
                         CASE WHEN json_type(a.metadata, '$.page') = 'integer' THEN json_extract(a.metadata, '$.page') END
                     END AS derived_page"""
        joins = f"""
            doc_search_rows sr JOIN doc_fts ON doc_fts.rowid = sr.rowid
            JOIN doc_versions v ON v.version_id = sr.version_id
            JOIN documents d ON d.document_id = v.document_id AND d.head_version_id = v.version_id
            JOIN doc_sections s ON s.version_id = sr.version_id AND s.ordinal = sr.ordinal
            LEFT JOIN doc_version_sources sources ON sources.version_id = v.version_id
                                                  AND s.page_metadata_json IS NULL
            LEFT JOIN artifacts a ON a.id = sources.raw_artifact_id
                                  AND substr(({source}), 1, 5) = 'blob_'
            JOIN blobs b ON b.media_json IS NOT NULL AND substr(b.body_hash, 1, 24) = CASE
                WHEN s.page_metadata_json IS NOT NULL THEN substr(v.raw_sha256, 1, 24)
                ELSE substr(({source}), 6) END
            JOIN blob_registrations r ON r.body_hash = b.body_hash
                                     AND (a.id IS NOT NULL OR r.document_id = d.document_id)
            JOIN documents rd ON rd.document_id = r.document_id"""
        clauses.extend(("sr.active = 1", "doc_fts MATCH ?", "(a.id IS NOT NULL OR v.raw_sha256 = b.body_hash)"))
        if omit_private:
            private = private_source_sql("'artifact'", "a.id")
            clauses.append(f"(a.id IS NULL OR NOT {private})")
        args.append(plan.match if plan else query)
    where = "WHERE " + " AND ".join(clauses) if clauses else ""
    hits = []
    counts = {}
    truncated = False
    rows = _query_rows(conn, columns, joins, where, args, order, limit + 1, offset,
                       snippet=query is not None, plan=plan, blob_hits=query is not None)
    for (digest, doc, title, blob_kind, effective, *match), description in rows:
        if len(hits) == limit:
            truncated = True
            break
        hit = {"blob_id": f"blob_{digest[:24]}", "document_id": doc, "title": title, "kind": blob_kind,
               **description}
        if match:
            version, heading, derived_kind, derived_page, snippet = match
            if derived_kind is not None:
                hit.update(version_id=version, derived_kind=derived_kind,
                           page=derived_page if type(derived_page) is int and derived_page > 0 else None,
                           snippet=snippet or "")
                hit.setdefault("match", "exact")
            else:
                hit.update(version_id=version, page=int(heading.removeprefix("Page ")))
            if project is None:
                if digest not in counts:
                    counts[digest] = conn.execute(
                        "SELECT count(*) FROM blob_registrations WHERE body_hash = ?", (digest,),
                    ).fetchone()[0]
                hit["registrations"] = counts[digest]
            if snippet:
                hit["snippet"] = snippet
        if not allow_private and effective == "private":
            hit = private_view(hit, keep=("blob_id", "document_id", "kind"), hide=("title",))
        hits.append(hit)
    result = {"hits": hits, "truncated": truncated}
    if result["truncated"]:
        result["next_cursor"] = prefix + str(offset + limit)
    return result


def _ranked_hits(conn: sqlite3.Connection, query: str, project: str,
                 document_id: str | None, limit: int, *, plan: FuzzyQuery | None,
                 allow_private: bool) -> list[dict[str, Any]]:
    where = "WHERE doc_fts MATCH ? AND d.project = ? AND (? IS NULL OR d.document_id = ?)"
    if not allow_private:
        private = private_source_sql("'version'", "v.version_id")
        where += f" AND NOT {private}"
    rows = _query_rows(
        conn, "d.document_id, v.version_id, s.ordinal, s.heading_path_json, s.body_hash, d.title",
        """doc_fts
           JOIN doc_search_rows r ON r.rowid = doc_fts.rowid AND r.active = 1
           JOIN doc_versions v ON v.version_id = r.version_id
           JOIN documents d ON d.document_id = v.document_id AND d.head_version_id = v.version_id
           JOIN doc_sections s ON s.version_id = r.version_id AND s.ordinal = r.ordinal""",
        where,
        (plan.match if plan else query, project, document_id, document_id),
        "bm25(doc_fts, 4.0, 1.0), d.document_id, s.ordinal", limit, snippet=True, plan=plan,
    )
    return [
        {"handle": handle(doc, version, {
            "ordinal": ordinal, "heading_path": json.loads(path), "body_hash": digest,
        }), **({"snippet": snippet} if snippet else {}), **({"title": title} if title else {}), **description}
        for (doc, version, ordinal, path, digest, title, snippet), description in rows
    ]


def search(conn: sqlite3.Connection, query: str, *, project: str | None = None,
           document_id: str | None = None, limit: int = 10, budget: int = 4000, fuzzy: bool = False,
           allow_private: bool = True) -> dict[str, Any]:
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
        hits = _ranked_hits(conn, query, project, document_id, limit + 1, plan=plan, allow_private=allow_private)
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
