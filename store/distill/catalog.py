"""SQLite reads and writes for typed distill, called with the Store lock held."""

from dataclasses import dataclass
import json
import math
import re
import sqlite3
import time
from uuid import uuid4

from store.distill.client import DistillError
from store.distill.evidence import Page, facts
from store.distill.normalize import date_bounds
from store.docs import storage
from store.docs.blobs import _lookup
from store.sensitivity import PRIVATE, Sensitivity, private_source_sql
from store.docs.search import _fts_error

_PAGE = re.compile(r"Page ([1-9][0-9]*)\Z")


def encode(data) -> str:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def text_arg(args, name, *, empty=False):
    value = args.get(name)
    if value is None:
        return None
    if not isinstance(value, str) or (not empty and not value.strip()):
        raise DistillError("invalid", f"{name} must be a {'string' if empty else 'nonempty string'}")
    return value


def pages_arg(args) -> tuple[int, ...] | None:
    page, pages = args.get("page"), args.get("pages")
    if page is not None:
        if pages is not None:
            raise DistillError("invalid", "provide either page or pages, not both")
        pages = [page]
    if pages is None:
        return None
    if (not isinstance(pages, list) or not pages
            or any(type(number) is not int or not 1 <= number < 2**63 for number in pages)):
        raise DistillError("invalid", "pages must be a nonempty array of positive integers")
    return tuple(sorted(set(pages)))


@dataclass(frozen=True)
class Selector:
    id: str | None
    document_id: str | None
    blob_id: str | None
    version_id: str | None
    pages: tuple[int, ...] | None

    @classmethod
    def from_args(cls, args):
        ids = {key: text_arg(args, key) for key in ("id", "document_id", "blob_id", "version_id")}
        if sum(ids[key] is not None for key in ("id", "document_id", "blob_id")) != 1:
            raise DistillError("invalid", "provide exactly one of id, document_id or blob_id")
        if ids["version_id"] is not None and ids["document_id"] is None:
            raise DistillError("invalid", "version_id requires document_id")
        return cls(**ids, pages=pages_arg(args))


@dataclass(frozen=True)
class Source:
    source_key: str
    title: str
    project: str | None
    document_id: str | None
    version_id: str | None
    artifact_id: str | None
    page_rows: tuple[tuple[int, str, bool], ...]
    artifacts: tuple[str, ...]

    @property
    def pages(self) -> tuple[int, ...]:
        return tuple(row[0] for row in self.page_rows) if self.artifact_id is None else (1,)

    @property
    def needs_review(self) -> bool:
        return any(row[2] for row in self.page_rows)


def resolve(conn, selector: Selector, allow_private=True) -> Source:
    policy = None if allow_private else Sensitivity(conn)
    if selector.id is not None:
        if policy is not None and policy.private(artifact_id=selector.id):
            raise DistillError("not_found", "source artifact not found")
        if selector.pages not in (None, (1,)):
            raise DistillError("not_found", "a text artifact has only page 1")
        row = conn.execute("""SELECT title, sha256, CASE WHEN json_valid(metadata)
                              THEN json_extract(metadata, '$.project') END
                              FROM artifacts WHERE id = ?""", (selector.id,)).fetchone()
        if row is None:
            raise DistillError("not_found", "source artifact not found")
        title, sha, project = row
        return Source(sha, title, project if isinstance(project, str) else None, None, None,
                      selector.id, (), (selector.id,))

    document = selector.document_id
    if selector.blob_id is not None:
        digest = _lookup(conn, selector.blob_id)[0]
        row = conn.execute(
            """SELECT d.document_id FROM blob_registrations r JOIN documents d USING(document_id)
               WHERE r.body_hash = ? ORDER BY d.rowid LIMIT 1""", (digest,),
        ).fetchone()
        if row is None:
            raise DistillError("not_found", "blob registration not found")
        document = row[0]
    result = conn.execute(
        """SELECT d.title, d.project, v.version_id, v.tree_hash, v.raw_artifact_id
           FROM documents d JOIN doc_versions v
             ON v.document_id = d.document_id AND v.version_id = coalesce(?, d.head_version_id)
           WHERE d.document_id = ?""", (selector.version_id, document),
    ).fetchone()
    if result is None or (policy is not None and policy.private(version_id=result[2])):
        raise DistillError("not_found", "document extraction version not found")
    title, project, version, tree_hash, raw_artifact = result
    wanted = set(selector.pages) if selector.pages is not None else None
    found = {}
    for heading, body, metadata in conn.execute(
        """SELECT heading, body_hash, page_metadata_json FROM doc_sections
           WHERE version_id = ? AND heading LIKE 'Page %' ORDER BY ordinal""", (version,),
    ):
        number = _page(heading)
        if number is None or (wanted is not None and number not in wanted):
            continue
        if number in found:
            raise DistillError("invalid", "document extraction has duplicate page headings")
        found[number] = (number, body, bool(json.loads(metadata).get("needs_review")) if metadata else False)
    if not found or (wanted is not None and wanted - found.keys()):
        raise DistillError("not_found", "requested pages were not found in the document extraction")
    sources = tuple(row[0] for row in conn.execute(
        """SELECT raw_artifact_id FROM doc_version_sources JOIN artifacts ON artifacts.id = raw_artifact_id
           WHERE version_id = ? ORDER BY raw_artifact_id""", (version,),
    ))
    if raw_artifact and raw_artifact not in sources:
        sources = (raw_artifact, *sources)
    return Source(tree_hash, title or document, project, document, version, None,
                  tuple(found[num] for num in sorted(found)), sources)


def _page(heading):
    match = _PAGE.fullmatch(heading or "")
    if match and len(match[1]) <= 19 and (page := int(match[1])) < 2**63:
        return page
    return None


def read_pages(conn, source: Source, allow_private=True) -> list[Page]:
    if not allow_private and Sensitivity(conn).private(artifact_id=source.artifact_id, version_id=source.version_id):
        raise DistillError("not_found", "distill source not found")
    if source.artifact_id is None:
        return [Page(number, storage.read_body(conn, body).decode("utf-8"), review)
                for number, body, review in source.page_rows]
    row = conn.execute("SELECT content FROM artifacts WHERE id = ?", (source.artifact_id,)).fetchone()
    if row is None:
        raise DistillError("not_found", "source artifact not found")
    try:
        content = row[0] if isinstance(row[0], str) else row[0].decode("utf-8")
    except UnicodeDecodeError:
        raise DistillError("invalid", "typed distill requires UTF-8 source text") from None
    return [Page(1, content)]


def cache_entry(conn, key: str, source: Source):
    return conn.execute(
        """SELECT id, content, (json_extract(metadata, '$.version_id') IS ?
                             AND json_extract(metadata, '$.source_artifact_id') IS ?) AS same_source
           FROM artifacts WHERE kind = 'distillation' AND producer = 'store-typed' AND json_valid(metadata)
             AND json_extract(metadata, '$.cache_key') = ?
           ORDER BY same_source DESC, rowid DESC LIMIT 1""", (source.version_id, source.artifact_id, key),
    ).fetchone()


def classification(conn, key):
    row = conn.execute("SELECT profile, confidence FROM distill_classifications WHERE cache_key = ?", (key,)).fetchone()
    return dict(row) if row is not None else None


def save_classification(conn, key, result, replace):
    conflict = "REPLACE" if replace else "IGNORE"
    conn.execute(f"INSERT OR {conflict} INTO distill_classifications VALUES (?, ?, ?)",
                 (key, result["profile"], result["confidence"]))


def index_record(conn, aid, source, profile, record):
    def rows():
        for path, fact in facts(record):
            span, value = fact["span"], fact["value"]
            encoded = encode(value)
            normalized = fact.get("normalized")
            number, date_start, date_end = None, None, None
            if isinstance(normalized, (int, float)):
                number = normalized
            if isinstance(normalized, str):
                date_start, date_end = date_bounds(normalized)
            elif fact.get("normalize_precision") == "year":
                date_start, date_end = date_bounds(f"{normalized:04}")
            annotation = (encode({key: fact[key] for key in ("normalized", "normalize_precision", "normalize_reason")
                                  if key in fact}) if "normalized" in fact else None)
            yield (aid, source.document_id, source.version_id, span["page"], profile, path,
                   value if isinstance(value, str) else encoded, encoded, span["start"], span["end"],
                   annotation, number, date_start, date_end)
    conn.executemany("""INSERT INTO distill_fields(artifact_id, document_id, version_id, page, profile,
                           path, value, value_json, span_start, span_end, normalization_json, normalized_number,
                           normalized_date_start, normalized_date_end) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                     rows())


def _query_arg(args):
    query = text_arg(args, "query")
    if query is not None and (len(query) > 1024 or "\x00" in query):
        raise DistillError("invalid", "query must be 1–1024 characters of FTS5 syntax")
    return query


def _numeric_bound(args, key):
    value = args.get(key)
    if value is None:
        return None
    if type(value) in (int, float):
        try:
            number = float(value)
        except OverflowError:
            pass
        else:
            if math.isfinite(number):
                return number
    raise DistillError("invalid", f"{key} must be a finite number")


def _date_bound(args, key, index):
    value = text_arg(args, key)
    if value is None:
        return None
    bounds = date_bounds(value)
    if bounds is None:
        raise DistillError("invalid", f"{key} must be an ISO date (YYYY, YYYY-MM or YYYY-MM-DD)")
    return bounds[index]


def _range_filters(args, conditions, params):
    minimum, maximum = (_numeric_bound(args, key) for key in ("min", "max"))
    start, end = _date_bound(args, "from", 0), _date_bound(args, "to", 1)
    numeric = minimum is not None or maximum is not None
    calendar = start is not None or end is not None
    if (numeric or calendar) and args.get("field") is None:
        raise DistillError("invalid", "range filters require field")
    if numeric and calendar:
        raise DistillError("invalid", "use either min/max or from/to, not both")
    if minimum is not None and maximum is not None and minimum > maximum:
        raise DistillError("invalid", "min must not exceed max")
    if start is not None and end is not None and start > end:
        raise DistillError("invalid", "from must not be after to")
    if calendar:
        conditions.append("f.normalized_date_start IS NOT NULL")
    for value, clause in ((minimum, "f.normalized_number >= ?"), (maximum, "f.normalized_number <= ?"),
                          (start, "f.normalized_date_end >= ?"), (end, "f.normalized_date_start <= ?")):
        if value is not None:
            conditions.append(clause)
            params.append(value)


def search(conn, args, allow_private=True):
    query = _query_arg(args)
    limit = args.get("limit", 20)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise DistillError("invalid", "limit must be between 1 and 100")
    params, conditions = [], []
    if query is not None:
        conditions.append("distill_fts MATCH ?")
        params.append(query)
    for key, clause in (("field", "f.path = ?"), ("value", "instr(lower(f.value), lower(?)) > 0"),
                        ("profile", "f.profile = ?"), ("project", "json_extract(a.metadata, '$.project') = ?")):
        value = text_arg(args, key)
        if value is not None:
            conditions.append(clause)
            params.append(value)
    _range_filters(args, conditions, params)
    omit_private = not allow_private and any(
        args.get(key) is not None for key in ("query", "field", "value", "min", "max", "from", "to")
    )
    if omit_private:
        private = private_source_sql("'artifact'", "f.artifact_id")
        conditions.append(f"NOT {private}")
    join = "JOIN distill_fts ON distill_fts.rowid = f.rowid" if query is not None else ""
    if args.get("project") is not None:
        join += " JOIN artifacts a ON a.id = f.artifact_id"
    where = "WHERE " + " AND ".join(conditions) if conditions else ""
    rank = "bm25(distill_fts), " if query is not None else ""
    try:
        rows = conn.execute(
            f"""SELECT f.artifact_id, f.document_id, f.version_id, f.page, f.path,
                       f.value_json, f.span_start, f.span_end, f.normalization_json FROM distill_fields f {join} {where}
                ORDER BY {rank}f.rowid DESC LIMIT ?""", (*params, limit),
        )
        hits = []
        policy = None if allow_private or omit_private else Sensitivity(conn)
        for aid, doc, ver, page, path, value, start, end, annotation in rows:
            hit = {"artifact_id": aid, "document_id": doc, "version_id": ver, "page": page}
            if policy is not None and policy.private(artifact_id=aid):
                hit.update(PRIVATE, path=None, value=None)
            else:
                hit.update(path=path, value=json.loads(value), span={"page": page, "start": start, "end": end})
                if annotation is not None:
                    hit.update(json.loads(annotation))
            hits.append(hit)
        return {"hits": hits}
    except sqlite3.OperationalError as exc:
        _fts_error(exc)
        raise


def create_job(conn, args, profile, model, allow_private=True):
    ids, query = args.get("ids"), _query_arg(args)
    project = text_arg(args, "project")
    direct = args.get("document_id") is not None or args.get("blob_id") is not None
    if sum((ids is not None, query is not None, direct)) != 1 or (query is not None) != (project is not None):
        raise DistillError("invalid", "provide exactly one of ids, document_id, blob_id or query with project")
    if args.get("id") is not None:
        raise DistillError("invalid", "use ids for an artifact batch")
    if not direct and (pages_arg(args) is not None or args.get("version_id") is not None):
        raise DistillError("invalid", "page and version selectors require a document or blob batch")
    if ids is not None:
        if not isinstance(ids, list) or any(not isinstance(aid, str) or not aid.strip() for aid in ids):
            raise DistillError("invalid", "ids must be a nonempty array of artifact IDs")
        if not allow_private:
            policy = Sensitivity(conn)
            if any(policy.private(artifact_id=aid) or conn.execute(
                "SELECT 1 FROM artifacts WHERE id = ?", (aid,),
            ).fetchone() is None for aid in ids):
                raise DistillError("not_found", "source artifact not found")
        sources = [{"id": aid} for aid in ids]
    elif direct:
        source = resolve(conn, Selector.from_args(args), allow_private)
        sources = [{"document_id": source.document_id, "version_id": source.version_id, "page": p}
                   for p in source.pages]
    else:
        sources = _query_sources(conn, query, project, allow_private=allow_private)
    if not sources:
        raise DistillError("not_found" if query else "invalid", "batch has no source items")
    job_id = f"dj_{uuid4().hex}"
    conn.execute("INSERT INTO distill_jobs VALUES (?, ?, ?, ?)", (job_id, profile, model, time.time()))
    conn.executemany("INSERT INTO distill_job_items(job_id, item, source_json) VALUES (?, ?, ?)", (
        (job_id, index, encode({**source, "allow_private": allow_private}))
        for index, source in enumerate(sources)
    ))
    return {"job_id": job_id, "items": len(sources)}


def _query_sources(conn, query, project, *, allow_private):
    if conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'doc_fts'").fetchone() is None:
        return []
    where = "WHERE doc_fts MATCH ? AND d.project = ?"
    if not allow_private:
        private = private_source_sql("'version'", "v.version_id")
        where += f" AND NOT {private}"
    try:
        rows = conn.execute(
            f"""SELECT d.document_id, v.version_id, s.heading FROM doc_fts
               JOIN doc_search_rows r ON r.rowid = doc_fts.rowid AND r.active = 1
               JOIN doc_versions v ON v.version_id = r.version_id
               JOIN documents d ON d.document_id = v.document_id AND d.head_version_id = v.version_id
               JOIN doc_sections s ON s.version_id = r.version_id AND s.ordinal = r.ordinal
               {where}
               ORDER BY bm25(doc_fts, 4.0, 1.0), d.document_id, s.ordinal""", (query, project),
        )
        return [{"document_id": doc, "version_id": ver, **({"page": page} if page else {})}
                for doc, ver, page in dict.fromkeys((doc, ver, _page(heading)) for doc, ver, heading in rows)]
    except sqlite3.OperationalError as exc:
        _fts_error(exc)
        raise


def next_item(conn):
    now = time.time()
    row = conn.execute(
        """SELECT i.job_id, i.item, i.source_json, j.profile, j.model, i.retry_count FROM distill_job_items i
           JOIN distill_jobs j USING(job_id)
           WHERE i.artifact_id IS NULL AND i.error_json IS NULL AND i.retry_at <= ?
           ORDER BY j.created_at, i.job_id, i.item LIMIT 1""", (now,),
    ).fetchone()
    if row is None:
        wake_at = conn.execute(
            "SELECT min(retry_at) FROM distill_job_items WHERE artifact_id IS NULL AND error_json IS NULL",
        ).fetchone()[0]
        return {} if wake_at is None else {"retry_in": max(0, wake_at - now)}
    job_id, item, source, profile, model, retry_count = row
    conn.execute("UPDATE distill_job_items SET started_at = ? WHERE job_id = ? AND item = ?", (now, job_id, item))
    request = json.loads(source)
    # Jobs queued before the origin gate have no record of the caller's trust.
    return {"job_id": job_id, "item": item, "retry_count": retry_count,
            "allow_private": request.pop("allow_private", False),
            "request": {**request, "profile": profile, "model": model}}


def finish_item(conn, item, result):
    error = result.get("error")
    binding = item["job_id"], item["item"]
    if error and error["code"] == "unavailable":
        delay = min(600, 5 * 2 ** min(item["retry_count"], 7))
        conn.execute("""UPDATE distill_job_items SET started_at = NULL, retry_at = ?, retry_count = retry_count + 1
                        WHERE job_id = ? AND item = ?""", (time.time() + delay, *binding))
    else:
        conn.execute("UPDATE distill_job_items SET artifact_id = ?, error_json = ? WHERE job_id = ? AND item = ?",
                     (result.get("artifact_id"), encode(error) if error else None, *binding))
    return {}


def job_status(conn, job_id, allow_private=True):
    if conn.execute("SELECT 1 FROM distill_jobs WHERE job_id = ?", (job_id,)).fetchone() is None:
        raise DistillError("not_found", "distill job not found")
    items, succeeded, failed, started = [], 0, 0, False
    policy = None if allow_private else Sensitivity(conn)
    for index, source, aid, error, start, retry_at in conn.execute(
        """SELECT item, source_json, artifact_id, error_json, started_at, retry_at
           FROM distill_job_items WHERE job_id = ? ORDER BY item""",
        (job_id,),
    ):
        started |= start is not None
        item = {"item": index, **json.loads(source), "status": "running" if start is not None else "pending"}
        item.pop("allow_private", None)
        hidden = policy is not None and policy.private(artifact_id=aid or item.get("id"),
                                                      document_id=item.get("document_id"),
                                                      version_id=item.get("version_id"))
        if aid is not None:
            succeeded += 1
            item.update(artifact_id=aid, status="succeeded")
        elif error is not None:
            failed += 1
            item.update(error=None if hidden else json.loads(error), status="failed")
        elif start is None and retry_at:
            item["retry_at"] = retry_at
        if hidden:
            item.update(PRIVATE)
        items.append(item)
    completed = succeeded + failed
    return {"job_id": job_id, "total": len(items), "completed": completed, "succeeded": succeeded,
            "failed": failed, "status": "completed" if completed == len(items) else ("running" if started else "queued"),
            "items": items}
