"""Document identity, manifests, local pack placement, and lifecycle roots."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO, TypedDict

from . import (
    DocumentConflict,
    DocumentError,
    DocumentInvalid,
    DocumentNotFound,
    DocumentUnavailable,
    PackIntegrityError,
    TierUnavailable,
)
from .packs import PackEntry, pack_path, read_footer, write_pack
from .placement import LOCAL_TIER, Pack

if TYPE_CHECKING:
    from khonliang_bus.docindex import MarkdownSection

Published = Callable[[sqlite3.Connection, str, str | None], None]


class IngestResult(TypedDict):
    document_id: str
    version_id: str
    tree_hash: str
    sections: int
    created: bool
    republished: bool


@contextmanager
def _write(conn: sqlite3.Connection) -> Iterator[None]:
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        return
    # In the Store this runs inside the same BEGIN IMMEDIATE as raw intake.
    conn.execute("SAVEPOINT doc_storage")
    try:
        yield
    except BaseException:
        conn.execute("ROLLBACK TO doc_storage")
        raise
    finally:
        conn.execute("RELEASE doc_storage")


def _data_dir(conn: sqlite3.Connection, data_dir: str | Path | None) -> Path:
    if data_dir is not None:
        return Path(data_dir)
    for _, name, path in conn.execute("PRAGMA database_list"):
        if name == "main" and path:
            return Path(path).parent
    raise DocumentInvalid("a data directory is required for an in-memory database")


def _extract(raw: bytes, media_type: str, extractor: str) -> tuple[str, str, tuple[MarkdownSection, ...]]:
    # The base Store upgrade and raw-artifact skills still work on older bus-lib.
    try:
        from khonliang_bus.docindex import MarkdownSection, extract_markdown_sections, normalize_text, section_hash, tree_hash
    except ModuleNotFoundError as exc:
        if exc.name != "khonliang_bus.docindex":
            raise
        raise DocumentUnavailable("document indexing requires khonliang-bus-lib with docindex") from exc

    if media_type == "text/markdown" and extractor == "markdown-v1":
        return "markdown", "1", extract_markdown_sections(raw)
    if media_type == "text/plain" and extractor in ("markdown-v1", "plain-v1"):
        body = normalize_text(raw)
        digest = section_hash(body)
        return "plain", "1", (MarkdownSection((), body, 0, len(body), digest, tree_hash(digest)),)
    raise DocumentInvalid("unsupported document media type or extractor")


def _read_legacy(conn: sqlite3.Connection, project: str, owner: str, id_kind: str, legacy_id: str):
    return conn.execute(
        """SELECT document_id, version_id FROM legacy_doc_ids
           WHERE project = ? AND owner = ? AND id_kind = ? AND legacy_id = ?""",
        (project, owner, id_kind, legacy_id),
    ).fetchone()


def resolve_legacy(
    conn: sqlite3.Connection, *, project: str, owner: str, id_kind: str, legacy_id: str,
) -> dict[str, str]:
    """Return the logical document and the exact version originally imported."""
    binding = _read_legacy(conn, project, owner, id_kind, legacy_id)
    if binding is None:
        raise DocumentNotFound("legacy document ID not found")
    return {"document_id": binding[0], "version_id": binding[1]}


def ingest_text(
    conn: sqlite3.Connection, *, project: str, owner: str, title: str, text: str | bytes,
    media_type: str, source_locator: str | None = None, legacy: str | tuple[str, str] | None = None,
    extractor: str = "markdown-v1", data_dir: str | Path | None = None,
    raw_artifact_id: str | None = None, on_version_published: Published | None = None,
) -> IngestResult:
    """Publish a canonical tree; look up documents by scoped legacy ID or source.

    A string legacy ID denotes a source locator alias, while an ``('artifact', id)``
    alias denotes a specific import and cannot be rebound. Versions bind the tree
    to its raw checksum, extraction recipe and source locator. A fresh ingest
    can republish an existing binding. The optional hook receives (conn, new
    head, previous head) before commit, and runs only when the head changes.
    """
    if not all(isinstance(value, str) and value.strip() for value in (project, owner)):
        raise DocumentInvalid("project and owner are required")
    if source_locator is not None and (not isinstance(source_locator, str) or not source_locator.strip()):
        raise DocumentInvalid("source locator must be a nonempty string")
    if isinstance(legacy, str):
        legacy = ("source", legacy)
    if legacy is not None and (
        not isinstance(legacy, tuple) or len(legacy) != 2
        or not all(isinstance(key, str) and key.strip() for key in legacy)
    ):
        raise DocumentInvalid("legacy ID must have a nonempty kind and ID")
    if not isinstance(text, (str, bytes)):
        raise DocumentInvalid("document text must be str or UTF-8 bytes")
    try:
        raw = text.encode("utf-8") if isinstance(text, str) else text
        extractor_name, extractor_version, sections = _extract(raw, media_type, extractor)
    except UnicodeError as exc:
        raise DocumentInvalid("document text is not valid UTF-8") from exc
    raw_sha256 = hashlib.sha256(raw).hexdigest()
    tree_hash = sections[0].tree_hash

    with _write(conn):
        if raw_artifact_id is not None:
            artifact = conn.execute(
                "SELECT sha256, size_bytes FROM artifacts WHERE id = ?", (raw_artifact_id,),
            ).fetchone()
            if artifact is None:
                raise DocumentNotFound("raw artifact not found")
            if tuple(artifact) != (raw_sha256, len(raw)):
                raise DocumentConflict("raw artifact does not match input text")

        alias = _read_legacy(conn, project, owner, *legacy) if legacy else None
        by_source = None
        if source_locator is not None:
            by_source = conn.execute(
                "SELECT document_id FROM documents WHERE project = ? AND owner = ? AND source_locator = ?",
                (project, owner, source_locator),
            ).fetchone()
        if alias is not None and by_source is not None and alias[0] != by_source[0]:
            raise DocumentConflict("legacy ID and source locator identify different documents")

        now = time.time()
        identity = alias if alias is not None else by_source
        previous_head = None
        if identity is None:
            while True:
                document_id = f"doc_{secrets.token_hex(12)}"
                inserted = conn.execute(
                    """INSERT INTO documents(document_id, project, owner, title, source_locator, media_type,
                                             created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(document_id) DO NOTHING""",
                    (document_id, project, owner, title, source_locator, media_type, now, now),
                )
                if inserted.rowcount == 1:
                    break
        else:
            document_id = identity[0]
            if conn.execute("SELECT 1 FROM blob_registrations WHERE document_id = ?", (document_id,)).fetchone():
                raise DocumentConflict("source locator belongs to a binary registration")
            row = conn.execute(
                "SELECT head_version_id FROM documents WHERE document_id = ? AND project = ? AND owner = ?",
                (document_id, project, owner),
            ).fetchone()
            if row is None:
                raise PackIntegrityError("legacy ID has no matching scoped document")
            previous_head = row[0]

        binding = (document_id, tree_hash, raw_sha256, extractor_name, extractor_version, source_locator)
        existing = conn.execute(
            """SELECT version_id FROM doc_versions
               WHERE document_id = ? AND tree_hash = ? AND coalesce(raw_sha256, '') = coalesce(?, '')
                 AND extractor = ? AND extractor_version = ?
                 AND coalesce(source_locator, '') = coalesce(?, '')""",
            binding,
        ).fetchone()
        version_id = existing[0] if existing is not None else None
        if legacy is not None and legacy[0] == "artifact" and alias is not None and alias[1] != version_id:
            raise DocumentConflict("legacy artifact ID does not match this immutable version")

        created = version_id is None
        if created:
            while True:
                version_id = f"ver_{secrets.token_hex(12)}"
                inserted = conn.execute(
                    """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256, extractor,
                                                extractor_version, source_locator, raw_artifact_id, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(version_id) DO NOTHING""",
                    (version_id, *binding, raw_artifact_id, now),
                )
                if inserted.rowcount == 1:
                    break
            _store_bodies(conn, data_dir, sections, now)
            _store_sections(conn, version_id, sections)
        if raw_artifact_id is not None:
            _bind_raw_source(conn, version_id, raw_artifact_id, now)
        head_changed = version_id != previous_head
        if head_changed:
            changed = conn.execute(
                """UPDATE documents SET head_version_id = ?, title = ?,
                       source_locator = coalesce(?, source_locator), media_type = ?, updated_at = ?
                   WHERE document_id = ? AND head_version_id IS ?""",
                (version_id, title, source_locator, media_type, now, document_id, previous_head),
            )
            if changed.rowcount != 1:
                raise DocumentConflict("document head changed during publication")
        if legacy is not None and alias is None:
            conn.execute(
                """INSERT INTO legacy_doc_ids(project, owner, id_kind, legacy_id, document_id, version_id)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (project, owner, *legacy, document_id, version_id),
            )
        if head_changed and on_version_published is not None:
            on_version_published(conn, version_id, previous_head)
    return {"document_id": document_id, "version_id": version_id, "tree_hash": tree_hash,
            "sections": len(sections), "created": created, "republished": head_changed and not created}


def _bind_raw_source(conn: sqlite3.Connection, version_id: str, artifact_id: str, now: float) -> None:
    added = conn.execute(
        """INSERT INTO doc_version_sources(version_id, raw_artifact_id) VALUES (?, ?)
           ON CONFLICT(version_id, raw_artifact_id) DO NOTHING""", (version_id, artifact_id),
    )
    if added.rowcount == 1:
        conn.execute(
            """INSERT INTO artifact_holds(artifact_id, holder, reason, created_at)
               VALUES (?, ?, 'document version source', ?)
               ON CONFLICT(artifact_id, holder) DO UPDATE SET expires_at = NULL""",
            (artifact_id, f"store:doc-version:{version_id}", now),
        )


def _store_bodies(
    conn: sqlite3.Connection, data_dir: str | Path | None, sections: tuple[MarkdownSection, ...], now: float,
) -> None:
    seen = set()
    missing = {}
    for section in sections:
        key = section.section_hash
        if key in seen:
            continue
        seen.add(key)
        try:
            present = read_body(conn, key)
        except DocumentNotFound:
            missing[key] = section.body
        else:
            if present != section.body:
                raise PackIntegrityError(f"body hash collision for {key}")
    if missing:
        store_pack_bodies(conn, data_dir, missing, now)


def store_pack_bodies(
    conn: sqlite3.Connection, data_dir: str | Path | None, bodies: dict[str, bytes | Path], now: float,
) -> None:
    """Install previously absent bodies and publish placement in the current transaction."""
    pack, entries = write_pack(_data_dir(conn, data_dir), bodies)
    publish_pack(conn, pack, entries, now)


def publish_pack(conn: sqlite3.Connection, pack: Pack, entries: list[PackEntry], now: float) -> None:
    """Publish the catalog for an already installed immutable pack."""
    conn.execute(
        """INSERT INTO packs(pack_key, tier, path_or_uri, size, footer_offset, created_at)
           VALUES (?, 'local', ?, ?, ?, ?)""",
        (pack.key, pack.path_or_uri, pack.size, pack.footer_offset, now),
    )
    conn.executemany(
        "INSERT INTO blobs(body_hash, size, codec) VALUES (?, ?, 'none')",
        ((entry.body_hash, entry.length) for entry in entries),
    )
    conn.executemany(
        "INSERT INTO blob_locations(body_hash, tier, pack_key, offset, length) VALUES (?, 'local', ?, ?, ?)",
        ((entry.body_hash, pack.key, entry.offset, entry.length) for entry in entries),
    )


def _store_sections(conn: sqlite3.Connection, version_id: str, sections: tuple[MarkdownSection, ...]) -> None:
    ordinals = {section.path: i for i, section in enumerate(sections)}
    parents = [ordinals[section.path[:-1]] for section in sections]
    subtree_sizes = [len(section.body) for section in sections]
    for i in range(len(sections) - 1, 0, -1):
        subtree_sizes[parents[i]] += subtree_sizes[i]

    def rows():
        for i, section in enumerate(sections):
            path = [{"label": segment.label, "level": segment.level, "ordinal": segment.ordinal}
                    for segment in section.path]
            heading = section.path[-1] if section.path else None
            yield (
                version_id, i, parents[i] if i else None, heading.level if heading else 0,
                heading.label if heading else None,
                json.dumps(path, ensure_ascii=False, separators=(",", ":")), heading.ordinal if heading else 0,
                section.section_hash, section.tree_hash, len(section.body), subtree_sizes[i],
            )

    conn.executemany(
        """INSERT INTO doc_sections(version_id, ordinal, parent_ordinal, level, heading, heading_path_json,
                                    sibling_ordinal, body_hash, subtree_hash, body_bytes, subtree_bytes)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""", rows(),
    )


def body_span(conn: sqlite3.Connection, body_hash: str) -> tuple[Pack, int, int]:
    row = conn.execute(
        """SELECT b.size, b.codec, l.pack_key, l.offset, l.length, p.path_or_uri, p.size, p.footer_offset
           FROM blobs b LEFT JOIN blob_locations l ON b.body_hash = l.body_hash AND l.tier = 'local'
           LEFT JOIN packs p ON l.pack_key = p.pack_key AND l.tier = p.tier
           WHERE b.body_hash = ?""", (body_hash,),
    ).fetchone()
    if row is None:
        raise DocumentNotFound("section body not found")
    body_size, codec, key, offset, length, path, pack_size, footer_offset = row
    if key is None:
        raise TierUnavailable("section body has no local placement")
    if (
        not isinstance(path, str) or codec != "none" or body_size != length
        or any(type(value) is not int for value in (body_size, offset, length, pack_size, footer_offset))
        or not 0 <= offset <= offset + length <= footer_offset < pack_size
    ):
        raise PackIntegrityError(f"invalid location for body {body_hash}")
    return Pack(key, path, pack_size, footer_offset), offset, length


def read_body(conn: sqlite3.Connection, body_hash: str) -> bytes:
    """Read and hash-check exactly one local body span, independently of its footer."""
    data = LOCAL_TIER.read_range(*body_span(conn, body_hash))
    if hashlib.sha256(data).hexdigest() != body_hash:
        raise PackIntegrityError(f"SHA-256 mismatch for body {body_hash}")
    return data


def copy_body(span: tuple[Pack, int, int], body_hash: str, destination: BinaryIO) -> None:
    """Stream and verify a resolved local span without using the DB connection."""
    pack, offset, remaining = span
    digest = hashlib.sha256()
    try:
        with open(pack.path_or_uri, "rb") as source:
            if os.fstat(source.fileno()).st_size != pack.size:
                raise PackIntegrityError(f"wrong size for pack {pack.key}")
            source.seek(offset)
            while remaining:
                chunk = source.read(min(remaining, 1024 * 1024))
                if not chunk:
                    raise PackIntegrityError(f"short body span for {body_hash}")
                destination.write(chunk)
                digest.update(chunk)
                remaining -= len(chunk)
    except OSError as exc:
        raise TierUnavailable("cannot copy local body") from exc
    if digest.hexdigest() != body_hash:
        raise PackIntegrityError(f"SHA-256 mismatch for body {body_hash}")


def resolve_head(conn: sqlite3.Connection, document_id: str) -> str:
    row = conn.execute(
        "SELECT head_version_id FROM documents WHERE document_id = ? AND head_version_id IS NOT NULL",
        (document_id,),
    ).fetchone()
    if row is None:
        raise DocumentNotFound("document head not found")
    return row[0]


def manifest(conn: sqlite3.Connection, version_id: str) -> list[dict]:
    cursor = conn.execute(
        """SELECT version_id, ordinal, parent_ordinal, level, heading, heading_path_json, sibling_ordinal,
                  body_hash, subtree_hash, body_bytes, subtree_bytes
           FROM doc_sections JOIN doc_versions USING (version_id)
           WHERE version_id = ? ORDER BY ordinal""", (version_id,),
    )
    fields = [field[0] for field in cursor.description]
    rows = []
    for record in cursor:
        row = dict(zip(fields, record))
        row["heading_path"] = json.loads(row.pop("heading_path_json"))
        rows.append(row)
    if not rows and conn.execute(
        """SELECT 1 FROM doc_versions JOIN blob_registrations USING(document_id)
           WHERE version_id = ? AND extractor = 'raw' AND extractor_version = '1'""", (version_id,),
    ).fetchone() is None:
        raise DocumentNotFound("document version manifest not found")
    return rows


def hold_version(conn: sqlite3.Connection, version_id: str, holder: str, reason: str) -> None:
    """Pin an exact version, after caller-side access checks; retries are idempotent."""
    if not all(isinstance(value, str) and value.strip() for value in (holder, reason)):
        raise DocumentInvalid("version hold requires a holder and reason")
    with _write(conn):
        if conn.execute("SELECT 1 FROM doc_versions WHERE version_id = ?", (version_id,)).fetchone() is None:
            raise DocumentNotFound("document version not found")
        conn.execute(
            """INSERT INTO doc_version_holds(version_id, holder, reason, created_at) VALUES (?, ?, ?, ?)
               ON CONFLICT(version_id, holder) DO NOTHING""", (version_id, holder, reason, time.time()),
        )


def release_version(conn: sqlite3.Connection, version_id: str, holder: str) -> None:
    """Release a pin without changing the current head or retiring history."""
    with _write(conn):
        conn.execute("DELETE FROM doc_version_holds WHERE version_id = ? AND holder = ?", (version_id, holder))


def referenced_blobs(conn: sqlite3.Connection, *, pack_key: str | None = None) -> set[str]:
    """Pack sweep roots: heads, pinned versions, and all other retained history.

    Before reclaiming a pack, lifecycle must recheck its members against these
    body hashes under the same writer transaction. A pack holding any referenced
    body is not reclaimable, even if the version that created it has retired.
    This helper does not decide version retirement or protect in-flight readers;
    callers must also honor the sweep grace period and drain pinned readers.
    """
    if pack_key is not None:
        return {row[0] for row in conn.execute(
            """SELECT l.body_hash FROM blob_locations l WHERE l.pack_key = ? AND (
                   EXISTS (SELECT 1 FROM doc_sections s JOIN doc_versions USING(version_id)
                           WHERE s.body_hash = l.body_hash)
                   OR EXISTS (SELECT 1 FROM blob_registrations r WHERE r.body_hash = l.body_hash))""",
            (pack_key,),
        )}
    return {row[0] for row in conn.execute(
        """SELECT body_hash FROM doc_sections JOIN doc_versions USING (version_id)
           UNION SELECT body_hash FROM blob_registrations""",
    )}


def rebuild_index_from_packs(conn: sqlite3.Connection, data_dir: str | Path) -> int:
    """Rebuild local locations from verified committed packs; return member count.

    The SQLite pack catalog supplies the trusted pack keys. Loose files written
    before a rollback or crash are not authoritative and are ignored. Existing
    locations stay intact on failure; remote rows and manifests are untouched.
    Run in Store's offline maintenance window, with no in-flight readers.
    """
    with _write(conn):
        conn.execute("DELETE FROM blob_locations WHERE tier = 'local'")
        count = 0
        for key, size, footer_offset in conn.execute(
            "SELECT pack_key, size, footer_offset FROM packs WHERE tier = 'local' ORDER BY pack_key",
        ).fetchall():
            path = str(pack_path(data_dir, key))
            for entry in read_footer(Pack(key, path, size, footer_offset)):
                inserted = conn.execute(
                    """INSERT INTO blob_locations(body_hash, tier, pack_key, offset, length)
                       SELECT body_hash, 'local', ?, ?, ? FROM blobs
                       WHERE body_hash = ? AND size = ? AND codec = 'none'
                       ON CONFLICT(body_hash, tier) DO NOTHING""",
                    (key, entry.offset, entry.length, entry.body_hash, entry.length),
                )
                if inserted.rowcount != 1:
                    raise PackIntegrityError(f"duplicate or mismatched body in pack {key}")
                count += 1
            conn.execute("UPDATE packs SET path_or_uri = ? WHERE pack_key = ?", (path, key))
        if conn.execute(
            """SELECT 1 FROM blobs WHERE NOT EXISTS (
                   SELECT 1 FROM blob_locations WHERE blob_locations.body_hash = blobs.body_hash)
               LIMIT 1""",
        ).fetchone():
            raise PackIntegrityError("rebuild leaves a known body without a placement")
    return count
