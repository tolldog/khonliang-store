"""Project the currently selected OCR pages into review without duplicating OCR text."""

from __future__ import annotations

import hashlib
import json
import re

from store.docs.storage import read_body
from store.review.items import OCR_OWNER, OCR_PREFIX

_PAGE_ID = re.compile(rf"{OCR_PREFIX}([0-9a-f]{{24}})_([1-9][0-9]*)_[0-9a-f]{{24}}")
_SCHEMA = {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}


def page_id(raw_hash, heading, body_hash, metadata):
    signature = hashlib.sha256(f"{body_hash}:{metadata}".encode()).hexdigest()[:24]
    return f"{OCR_PREFIX}{raw_hash[:24]}_{heading[5:]}_{signature}"


def pages(conn, *, item_id=None, with_text=False):
    predicate, args = "", ()
    if item_id is not None:
        match = _PAGE_ID.fullmatch(item_id)
        if match is None:
            return
        predicate = "AND substr(r.body_hash, 1, 24) = ? AND s.heading = ?"
        args = (match[1], f"Page {match[2]}")
    rows = conn.execute(
        f"""WITH candidates AS (
            SELECT r.body_hash AS raw_hash, s.heading, s.body_hash, s.page_metadata_json,
                   d.title, v.created_at, row_number() OVER (
                       PARTITION BY r.body_hash, s.heading
                       ORDER BY v.extraction_selected_at DESC, d.rowid, v.rowid DESC
                   ) AS choice
            FROM blob_registrations r JOIN documents d USING(document_id)
            JOIN doc_versions v USING(document_id) JOIN doc_sections s USING(version_id)
            WHERE v.raw_sha256 = r.body_hash AND v.extraction_selected_at IS NOT NULL
              AND s.page_metadata_json IS NOT NULL {predicate}
        ) SELECT * FROM candidates WHERE choice = 1
          AND json_extract(page_metadata_json, '$.needs_review') = 1""", args,
    )
    for raw_hash, heading, body_hash, metadata, title, created_at, _ in rows:
        current_id = page_id(raw_hash, heading, body_hash, metadata)
        if item_id is not None and current_id != item_id:
            continue
        meta = json.loads(metadata)
        confidence = meta.get("confidence")
        yield {
            "item_id": current_id, "owner_agent": OCR_OWNER, "kind": "ocr_page", "status": "pending", "version": 1,
            "title": f"{title or 'OCR'} · {heading}", "created_at": created_at,
            "confidence": min(1, max(0, confidence)) if confidence is not None else 0,
            "summary": meta.get("review_reason") or "OCR marked this page for review.",
            "fields": {"text": read_body(conn, body_hash).decode("utf-8")} if with_text else {},
            "sources": [f"blob_{raw_hash[:24]}"], "sensitivity": "public", "actions": ["confirm", "edit", "reject"],
            "field_schema": _SCHEMA,
            "ocr": {"page": int(heading[5:]), "low_confidence_words": meta.get("low_confidence_words", [])},
        }


def corrections(conn, version_id, wanted):
    """Latest applied edit for each requested page of the selected extraction."""
    rows = conn.execute(
        """SELECT v.raw_sha256, s.heading, s.body_hash, s.page_metadata_json
           FROM doc_versions v JOIN doc_sections s USING(version_id)
           WHERE v.version_id = ? AND s.page_metadata_json IS NOT NULL ORDER BY s.ordinal""", (version_id,),
    )
    result = {}
    for digest, heading, body_hash, meta in rows:
        number = int(heading[5:])
        if number not in wanted or not json.loads(meta).get("needs_review"):
            continue
        verdict = conn.execute(
            """SELECT verdict_id, edited_json, reviewer, decided_at FROM review_verdicts
               JOIN review_delivery USING(seq) WHERE item_id = ? AND action = 'edit'
               AND delivered_at IS NOT NULL ORDER BY seq DESC LIMIT 1""", (page_id(digest, heading, body_hash, meta),),
        ).fetchone()
        if verdict is not None:
            result[number] = {"verdict_id": verdict[0], "text": json.loads(verdict[1])["text"],
                              "reviewer": verdict[2], "decided_at": verdict[3]}
    return result
