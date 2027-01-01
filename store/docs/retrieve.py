"""Project-scoped navigation and verified retrieval over immutable versions."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from store.artifacts import artifact_error
from store.sensitivity import PRIVATE, Sensitivity, private_view


class DocumentResponseError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


# The connector uses the default JSON separators and ASCII escaping. Count the
# structured result once, not an additional copy of it in a text field.
def wire_size(value: Any) -> int:
    return len(json.dumps(value, allow_nan=False))


def budget_error() -> DocumentResponseError:
    return DocumentResponseError("budget", "document response does not fit budget_chars")


def error_response(code: str, message: str, budget: int, *,
                   section_handle: dict | None = None) -> dict[str, Any]:
    full = artifact_error(code, message)
    if section_handle is not None:
        full["handle"] = section_handle
    if wire_size(full) <= budget:
        return full
    minimal = {"error": {"code": code}}
    if section_handle is not None and wire_size({**minimal, "handle": section_handle}) <= budget:
        return {**minimal, "handle": section_handle}
    if wire_size(minimal) <= budget:
        return minimal
    # An impossible budget is rejected with a fixed, input-independent error,
    # outside the requested (too-small to encode any typed error) budget.
    return {"error": {"code": "budget"}}


def handle(document_id: str, version_id: str, row: Any) -> dict[str, Any]:
    return {
        "document_id": document_id, "version_id": version_id,
        "ordinal": row["ordinal"], "heading_path": row["heading_path"],
        "body_hash": row["body_hash"],
    }


def _path(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list) or any(
        not isinstance(segment, dict) or set(segment) != {"label", "level", "ordinal"}
        or not isinstance(segment["label"], str)
        or type(segment["level"]) is not int or not 1 <= segment["level"] <= 6
        or type(segment["ordinal"]) is not int or segment["ordinal"] < 1
        for segment in value
    ):
        raise DocumentResponseError("invalid", "path must contain exact heading segments")
    return value


def _cursor(value: str | None, mode: str) -> tuple[str | None, int | None, int]:
    if value is None:
        return None, None, 0
    parts = value.split(":")
    try:
        if len(parts) == 4 and parts[0] == mode and parts[1].startswith("ver_"):
            ordinal, start = int(parts[2]), int(parts[3])
            if 0 <= start <= 2**63 - 1 and 0 <= ordinal <= 2**63 - 1:
                return parts[1], ordinal, start
    except ValueError:
        pass
    raise DocumentResponseError("invalid", "invalid document cursor")


def project_scope(conn: sqlite3.Connection, project: str | None, *,
                  document_id: str | None = None, version_id: str | None = None) -> str:
    """Resolve an explicit scope or infer it from a Store-issued identifier."""
    if project:
        return project
    if document_id:
        row = conn.execute("SELECT project FROM documents WHERE document_id = ?", (document_id,)).fetchone()
    elif version_id:
        row = conn.execute(
            """SELECT d.project FROM documents d JOIN doc_versions v ON v.document_id = d.document_id
               WHERE v.version_id = ?""",
            (version_id,),
        ).fetchone()
    else:
        raise DocumentResponseError("invalid", "project scope or a document identifier is required")
    if row is None:
        raise DocumentResponseError("not_found", "document version not found")
    return row[0]


def _version(conn: sqlite3.Connection, project: str, document_id: str | None,
             version_id: str | None) -> tuple[str, str, str, str | None]:
    row = conn.execute(
        """SELECT d.document_id, v.version_id, v.tree_hash, v.source_locator
           FROM documents d JOIN doc_versions v
           ON v.document_id = d.document_id AND v.version_id = COALESCE(?, d.head_version_id)
           WHERE d.project = ? AND (? IS NULL OR d.document_id = ?)""",
        (version_id, project, document_id, document_id),
    ).fetchone()
    if row is None:
        raise DocumentResponseError("not_found", "document version not found")
    return tuple(row)


def _outline(document_id: str, version_id: str, tree_hash: str, rows: list[dict],
             start: int, budget: int, *, hidden: bool) -> dict[str, Any]:
    if start and start >= len(rows):
        raise DocumentResponseError("invalid", "outline cursor is out of range")
    sections: list[dict] = []
    result = {"document_id": document_id, "version_id": version_id, "tree_hash": tree_hash,
              "sections": sections, "cursor": None, **(PRIVATE if hidden else {})}
    size = wire_size(result)
    for index in range(start, len(rows)):
        row = rows[index]
        section = handle(document_id, version_id, row)
        section.update((key, row[key]) for key in (
            "parent_ordinal", "level", "heading", "subtree_hash", "body_bytes", "subtree_bytes",
        ))
        if hidden:
            section = private_view(section, keep=("document_id", "version_id", "ordinal", "parent_ordinal", "level",
                                                  "body_hash", "subtree_hash"),
                                   hide=("heading", "heading_path"))
        entry = wire_size(section) + (2 if sections else 0)
        cursor = f"outline:{version_id}:0:{index + 1}" if index + 1 < len(rows) else None
        if size + entry + wire_size(cursor) - 4 > budget:
            break
        sections.append(section)
        result["cursor"] = cursor
        size += entry
    if (start < len(rows) and not sections) or size > budget:
        raise budget_error()
    return result


def _section(section_handle: dict, data: bytes, start: int, budget: int) -> dict[str, Any]:
    if start and (start >= len(data) or data[start] & 0xC0 == 0x80):
        raise DocumentResponseError("invalid", "section cursor is not a UTF-8 boundary")
    # A code point needs at most four bytes; inspect only a bounded prefix,
    # rounding down if that bound falls inside a code point.
    stop = min(len(data), start + 4 * budget)
    while stop < len(data) and data[stop] & 0xC0 == 0x80:
        stop -= 1
    text = data[start:stop].decode("utf-8")
    result = {"handle": section_handle, "body": "", "start_byte": start,
              "end_byte": start, "cursor": None}
    base = wire_size(result) - len(str(start)) - 2  # replace end_byte and body string

    def page(count: int) -> bool:
        body = text[:count]
        end = start + len(body.encode("utf-8"))
        cursor = f"section:{section_handle['version_id']}:{section_handle['ordinal']}:{end}" if end < len(data) else None
        if base + len(str(end)) + wire_size(body) + wire_size(cursor) - 4 > budget:
            return False
        result.update(body=body, end_byte=end, cursor=cursor)
        return True

    if page(len(text)):
        return result
    low, high = 0, len(text) - 1
    while low < high:
        mid = (low + high + 1) // 2
        if page(mid):
            low = mid
        else:
            high = mid - 1
    if not low:
        raise budget_error()
    return result


def _cite(section_handle: dict, data: bytes, anchor: Any, locator: str | None,
          budget: int) -> dict[str, Any]:
    from khonliang_bus.docindex import match_quote_anchor

    match = match_quote_anchor(data, anchor)
    if match.span is None:
        if match.status == "ambiguous":
            raise DocumentResponseError("ambiguous", "quote matches multiple spans")
        raise DocumentResponseError("stale_anchor", "quote no longer matches this section")
    start, end = match.span
    result = {"handle": section_handle, "exact": anchor.exact, "start_byte": start, "end_byte": end}
    size = wire_size(result)
    if size > budget:
        raise budget_error()
    # At most 80 characters on either side; byte slicing needs only 320 bytes.
    fields = (
        ("source_locator", locator),
        ("context_before", data[max(0, start - 320):start].decode("utf-8", errors="ignore")[-80:]),
        ("context_after", data[end:end + 320].decode("utf-8", errors="ignore")[:80]),
    )
    for key, value in fields:
        if value:
            extra = wire_size({key: value})
            if size + extra <= budget:
                result[key] = value
                size += extra
    return result


def retrieve(conn: sqlite3.Connection, *, mode: str, project: str | None, budget: int,
             document_id: str | None = None, version_id: str | None = None,
             path: Any = None, body_hash: str | None = None, anchor: Any = None,
             cursor: str | None = None, allow_private: bool = True) -> dict[str, Any]:
    from store.docs import storage

    if budget < 1:
        raise budget_error()
    if mode not in {"outline", "section", "cite"}:
        raise DocumentResponseError("invalid", "invalid document excerpt mode")
    pinned, ordinal, start = _cursor(cursor, mode)
    if pinned and version_id and pinned != version_id:
        raise DocumentResponseError("invalid", "cursor belongs to another version")
    version_id = pinned or version_id
    if not (document_id or version_id):
        raise DocumentResponseError("invalid", "document_id or version_id is required")
    if mode == "cite" and not version_id:
        raise DocumentResponseError("invalid", "citations require a pinned version_id")
    project = project_scope(conn, project, document_id=document_id, version_id=version_id)
    document_id, version_id, tree_hash, locator = _version(conn, project, document_id, version_id)
    hidden = not allow_private and Sensitivity(conn).private(document_id=document_id, version_id=version_id)
    if hidden and mode != "outline":
        fields = ("body",) if mode == "section" else ("exact", "source_locator", "context_before", "context_after")
        result = {"handle": {"document_id": document_id, "version_id": version_id, "heading_path": None},
                  **dict.fromkeys(fields), **PRIVATE}
        if wire_size(result) > budget:
            raise budget_error()
        return result
    rows = storage.manifest(conn, version_id)
    if mode == "outline":
        return _outline(document_id, version_id, tree_hash, rows, start, budget, hidden=hidden)
    if path is not None:
        path = _path(path)
    if path is None and body_hash is None and ordinal is None:
        raise DocumentResponseError("invalid", "path or body_hash is required")
    candidates = [row for row in rows if
                  (ordinal is None or row["ordinal"] == ordinal)
                  and (path is None or row["heading_path"] == path)
                  and (body_hash is None or row["body_hash"] == body_hash)]
    if not candidates:
        code = "stale_anchor" if mode == "cite" and body_hash else "not_found"
        raise DocumentResponseError(code, "section not found in the addressed version")
    if len(candidates) != 1:
        raise DocumentResponseError("ambiguous", "body_hash matches multiple sections; supply path")
    section_handle = handle(document_id, version_id, candidates[0])
    if mode == "cite":
        from khonliang_bus.docindex import QuoteAnchor

        if not isinstance(anchor, dict):
            raise DocumentResponseError("invalid", "cite mode requires a quote anchor object")
        anchor = QuoteAnchor.from_wire(anchor)
    try:
        data = storage.read_body(conn, section_handle["body_hash"])
    except storage.DocumentError as exc:
        if exc.code != "tier_unavailable":
            raise
        return error_response(exc.code, str(exc), budget, section_handle=section_handle)
    if mode == "section":
        return _section(section_handle, data, start, budget)
    return _cite(section_handle, data, anchor, locator, budget)
