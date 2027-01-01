"""Select OCR by raw bytes, and bind the selected manifests to registrations."""

from __future__ import annotations

import secrets
from dataclasses import dataclass, replace

from .search import index_version


@dataclass(frozen=True, slots=True)
class Selection:
    version_id: str
    digest: str
    tree_hash: str
    extractor: str
    extractor_version: str
    model: str
    created_at: float
    selected_at: float


def selections(conn, digest: str, *, recipe: tuple[str, str] | None = None) -> list[Selection]:
    columns = """v.version_id, v.raw_sha256, v.tree_hash, v.extractor, v.extractor_version,
                 v.extraction_model, v.created_at, v.extraction_selected_at"""
    candidates = """FROM blob_registrations r JOIN doc_versions v USING(document_id)
                    WHERE r.body_hash = ? AND v.raw_sha256 = r.body_hash AND v.extraction_selected_at IS NOT NULL"""
    if recipe is not None:
        rows = conn.execute(
            f"""SELECT {columns} {candidates} AND v.extractor = ? AND v.extractor_version = ?
                ORDER BY v.extraction_selected_at DESC, v.rowid DESC LIMIT 1""", (digest, *recipe),
        )
    else:
        rows = conn.execute(
            f"""SELECT version_id, raw_sha256, tree_hash, extractor, extractor_version, extraction_model,
                       created_at, extraction_selected_at FROM (
                    SELECT {columns}, v.rowid AS row_order, row_number() OVER (
                        PARTITION BY v.extractor, v.extractor_version
                        ORDER BY v.extraction_selected_at DESC, v.rowid DESC
                    ) AS choice {candidates}
                ) WHERE choice = 1 ORDER BY extraction_selected_at DESC, row_order DESC""", (digest,),
        )
    return [Selection(*row) for row in rows]


def binding(conn, document_id, digest, tree_hash, extractor, extractor_version, locator):
    return conn.execute(
        """SELECT version_id, extraction_selected_at, created_at FROM doc_versions
           WHERE document_id = ? AND tree_hash = ? AND raw_sha256 = ?
           AND extractor = ? AND extractor_version = ? AND source_locator IS ?""",
        (document_id, tree_hash, digest, extractor, extractor_version, locator),
    ).fetchone()


def select_version(conn, document_id, choice: Selection):
    # Selection can change, but pinned versions and their manifests do not.
    conn.execute(
        """UPDATE doc_versions SET extraction_selected_at = NULL WHERE document_id = ? AND raw_sha256 = ?
           AND extractor = ? AND extractor_version = ? AND extraction_selected_at IS NOT NULL AND version_id <> ?""",
        (document_id, choice.digest, choice.extractor, choice.extractor_version, choice.version_id),
    )
    conn.execute(
        """UPDATE doc_versions SET extraction_selected_at = ?
           WHERE version_id = ? AND extraction_selected_at IS NOT ?""",
        (choice.selected_at, choice.version_id, choice.selected_at),
    )


def move_head(conn, document_id, head, version_id, now, equivalent_version_id=None):
    if version_id != head:
        conn.execute("UPDATE documents SET head_version_id = ?, updated_at = ? WHERE document_id = ?",
                     (version_id, now, document_id))
        index_version(conn, version_id, head, equivalent_version_id=equivalent_version_id)


def _copy_manifest(conn, document_id, locator, version_id, source: Selection):
    conn.execute(
        """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256, extractor,
               extractor_version, source_locator, created_at, extraction_model, extraction_selected_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (version_id, document_id, source.tree_hash, source.digest, source.extractor, source.extractor_version,
         locator, source.created_at, source.model, source.selected_at),
    )
    conn.execute(
        """INSERT INTO doc_sections(version_id, ordinal, parent_ordinal, level, heading, heading_path_json,
               sibling_ordinal, body_hash, subtree_hash, body_bytes, subtree_bytes, page_metadata_json)
           SELECT ?, ordinal, parent_ordinal, level, heading, heading_path_json, sibling_ordinal, body_hash,
                  subtree_hash, body_bytes, subtree_bytes, page_metadata_json
           FROM doc_sections WHERE version_id = ?""", (version_id, source.version_id),
    )


def sync_registration(conn, document_id, head, locator, choices: list[Selection], now, *, dry_run=False):
    """Bind these selected recipes; make the first the head. Caller owns the transaction."""
    changed, created = False, 0
    for index, source in enumerate(choices):
        existing = binding(conn, document_id, source.digest, source.tree_hash, source.extractor,
                           source.extractor_version, locator)
        if existing is None:
            changed = True
            created += 1
            if dry_run:
                continue
            version_id = f"ver_{secrets.token_hex(12)}"
            _copy_manifest(conn, document_id, locator, version_id, source)
        else:
            version_id, selected_at, _ = existing
            changed |= selected_at != source.selected_at
        if not dry_run:
            select_version(conn, document_id, replace(source, version_id=version_id))
        if index == 0 and version_id != head:
            changed = True
            if not dry_run:
                move_head(conn, document_id, head, version_id, now, equivalent_version_id=source.version_id)
    return changed, created


def registrations(conn, digest):
    return conn.execute(
        """SELECT d.document_id, d.head_version_id, d.source_locator FROM blob_registrations r
           JOIN documents d USING(document_id) WHERE r.body_hash = ? ORDER BY d.rowid""", (digest,),
    )
PY