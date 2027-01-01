import builtins
import hashlib
import re
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from store.docs import storage
from store.docs.storage import (
    DocumentConflict,
    DocumentInvalid,
    DocumentNotFound,
    DocumentUnavailable,
    hold_version,
    ingest_text,
    manifest,
    read_body,
    referenced_blobs,
    release_version,
    resolve_head,
    resolve_legacy,
)
from store.local_store import _SCHEMA
from store.schema import migrate


@pytest.fixture
def conn(tmp_path):
    with closing(sqlite3.connect(tmp_path / "store.db")) as conn:
        conn.executescript(_SCHEMA)
        migrate(conn)
        yield conn


def ingest(conn, text, **overrides):
    pytest.importorskip("khonliang_bus.docindex")
    options = {"project": "research", "owner": "lab", "title": "Example",
               "media_type": "text/markdown", "source_locator": "paper:1"}
    return ingest_text(conn, text=text, **(options | overrides))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def test_golden_markdown_manifest(conn):
    raw = "Préface\r\n# Café\r\n```md\r\n# literal\r\n```\r\n### répété\r\nA\rB\r\n### répété\r\nC\r\n"
    result = ingest(conn, raw, legacy="old-paper")
    rows = manifest(conn, result["version_id"])
    bodies = ["Préface\n", "```md\n# literal\n```\n", "A\nB\n", "C\n"]
    bodies = [body.encode() for body in bodies]
    parent = {"label": "Café", "level": 1, "ordinal": 1}
    assert [row["heading_path"] for row in rows] == [
        [], [parent], [parent, {"label": "répété", "level": 3, "ordinal": 1}],
        [parent, {"label": "répété", "level": 3, "ordinal": 2}],
    ]
    assert [row["parent_ordinal"] for row in rows] == [None, 0, 1, 1]
    assert [row["body_hash"] for row in rows] == list(map(digest, bodies))
    assert [read_body(conn, row["body_hash"]) for row in rows] == bodies
    lengths = list(map(len, bodies))
    assert [row["body_bytes"] for row in rows] == lengths
    assert [row["subtree_bytes"] for row in rows] == [sum(lengths), sum(lengths[1:]), *lengths[2:]]
    assert rows[0]["subtree_hash"] == result["tree_hash"]
    assert re.fullmatch(r"ver_[0-9a-f]{24}", result["version_id"])
    assert result["sections"] == len(rows)
    assert resolve_head(conn, result["document_id"]) == result["version_id"]
    assert resolve_legacy(conn, project="research", owner="lab", id_kind="source", legacy_id="old-paper") == {
        key: result[key] for key in ("document_id", "version_id")
    }


def test_reingest_and_revisions_reuse_local_placements(conn):
    events = []

    def published(tx, version, previous):
        assert tx.in_transaction
        assert manifest(tx, version)
        events.append((version, previous))

    first_text = "# first\r\nunchanged\r\n# second\r\nold\r\n# third\r\nunchanged\r\n"
    first = ingest(conn, first_text, legacy="same", on_version_published=published)
    one = first["version_id"]
    identical = ingest(conn, first_text, on_version_published=published)
    assert identical == first | {"created": False}
    assert conn.execute("SELECT count(*) FROM packs").fetchone()[0] == 1
    original = dict(conn.execute("SELECT body_hash, pack_key FROM blob_locations"))
    assert len(original) == 3  # no additional location for the duplicate body

    second = ingest(conn, first_text.replace("old", "new"), source_locator=None, legacy="same",
                    on_version_published=published)
    two = second["version_id"]
    assert second["created"] and second["document_id"] == first["document_id"] and two != one
    assert conn.execute("SELECT count(*) FROM packs").fetchone()[0] == 2
    revised = dict(conn.execute("SELECT body_hash, pack_key FROM blob_locations"))
    assert {key: revised[key] for key in original} == original
    assert set(revised) - set(original) == {digest(b"new\n")}
    assert revised[digest(b"new\n")] not in original.values()
    before = manifest(conn, one)
    after = manifest(conn, two)
    assert after[1]["subtree_hash"] == before[1]["subtree_hash"]
    assert after[2]["subtree_hash"] != before[2]["subtree_hash"]
    assert read_body(conn, before[2]["body_hash"]) == b"old\n"

    assert ingest(conn, first_text, on_version_published=published) == first | {"created": False, "republished": True}
    assert resolve_head(conn, first["document_id"]) == one
    assert resolve_legacy(conn, project="research", owner="lab", id_kind="source", legacy_id="same")["version_id"] == one
    assert events == [(one, None), (two, one), (one, two)]


def test_extractor_version_is_part_of_the_binding(conn, monkeypatch):
    raw = "# heading\nsame body\n"
    original = ingest(conn, raw, legacy="paper")
    extract = storage._extract

    def bumped(*args):
        name, _, sections = extract(*args)
        return name, "2", sections

    monkeypatch.setattr(storage, "_extract", bumped)
    revised = ingest(conn, raw, legacy="paper")
    assert revised["created"] and revised["version_id"] != original["version_id"]
    assert revised["tree_hash"] == original["tree_hash"]
    assert resolve_head(conn, original["document_id"]) == revised["version_id"]
    assert ingest(conn, raw, legacy="paper") == revised | {"created": False}
    assert dict(conn.execute("SELECT version_id, extractor_version FROM doc_versions")) == {
        original["version_id"]: "1", revised["version_id"]: "2",
    }
    assert conn.execute("SELECT count(*) FROM packs").fetchone()[0] == 1


def test_identical_concurrent_ingests_create_one_binding(conn):
    pytest.importorskip("khonliang_bus.docindex")
    path = conn.execute("PRAGMA database_list").fetchone()[2]
    start = Barrier(2, timeout=2)

    def publish():
        with closing(sqlite3.connect(path)) as writer:
            start.wait()
            return ingest(writer, "one revision", source_locator=None, legacy="source")

    with ThreadPoolExecutor(max_workers=2) as pool:
        left, right = list(pool.map(lambda _: publish(), range(2)))
    assert left["version_id"] == right["version_id"]
    assert left["document_id"] == right["document_id"]
    assert left["created"] != right["created"]
    assert conn.execute("SELECT count(*) FROM doc_versions").fetchone()[0] == 1
    # The database rejects SQL clients that try to duplicate a binding, even
    # when one locator is NULL and the other is empty.
    with pytest.raises(sqlite3.IntegrityError, match="idx_doc_versions_binding"), conn:
        conn.execute(
            """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256,
                                        extractor, extractor_version, source_locator, created_at)
               SELECT 'duplicate', document_id, tree_hash, raw_sha256,
                      extractor, extractor_version, '', created_at FROM doc_versions""",
        )


def test_source_locator_revision_keeps_original_binding(conn):
    raw = "same source text"
    original = ingest(conn, raw, legacy="paper", source_locator="paper:1")
    revised = ingest(conn, raw, legacy="paper", source_locator="paper:2")
    assert revised["created"] and revised["version_id"] != original["version_id"]
    assert revised["document_id"] == original["document_id"]
    assert revised["tree_hash"] == original["tree_hash"]
    assert dict(conn.execute("SELECT version_id, source_locator FROM doc_versions")) == {
        original["version_id"]: "paper:1", revised["version_id"]: "paper:2",
    }
    assert resolve_head(conn, original["document_id"]) == revised["version_id"]
    assert ingest(conn, raw, legacy="paper", source_locator="paper:1") == original | {
        "created": False, "republished": True,
    }


def test_scoped_identity_and_conflicting_aliases(conn):
    first = ingest(conn, "x", legacy="id")
    other = ingest(conn, "x", legacy="id", project="other")
    assert first["document_id"] != other["document_id"]
    assert conn.execute("SELECT count(*) FROM packs").fetchone()[0] == 1
    ingest(conn, "x", source_locator="paper:2")
    with pytest.raises(DocumentConflict, match="different documents"):
        ingest(conn, "x", legacy="id", source_locator="paper:2")
    artifact = ("artifact", "art_legacy")
    import_one = ingest(conn, "orig\r\n", legacy=artifact, source_locator=None)
    assert ingest(conn, "orig\r\n", legacy=artifact, source_locator=None) == import_one | {"created": False}
    with pytest.raises(DocumentConflict, match="immutable version"):
        ingest(conn, "orig\n", legacy=artifact, source_locator=None)
    assert resolve_head(conn, import_one["document_id"]) == import_one["version_id"]
    with pytest.raises(DocumentNotFound):
        resolve_legacy(conn, project="research", owner="another", id_kind="source", legacy_id="id")


def test_plain_text_and_invalid_utf8(conn):
    raw = "# literal\r\nCafe\u0301\r"
    result = ingest(conn, raw.encode(), media_type="text/plain")
    row, = manifest(conn, result["version_id"])
    assert row["heading_path"] == []
    assert read_body(conn, row["body_hash"]) == "# literal\nCafe\u0301\n".encode()
    assert row["body_hash"] != digest("# literal\nCafé\n".encode())
    assert tuple(conn.execute("SELECT extractor, extractor_version, raw_sha256 FROM doc_versions").fetchone()) == (
        "plain", "1", digest(raw.encode()),
    )
    with pytest.raises(DocumentInvalid, match="not valid UTF-8"):
        ingest(conn, b"\xff")
    with pytest.raises(DocumentNotFound):
        manifest(conn, "missing")


def test_head_and_pins_protect_packs_and_raw_artifacts(conn):
    raw = b"# chapter\r\nold edition\r\n"
    with conn:
        conn.execute(
            "INSERT INTO artifacts(id, kind, title, size_bytes, sha256, content) VALUES (?, 'doc', 'Original', ?, ?, ?)",
            ("art_original", len(raw), digest(raw), raw.decode()),
        )
    with pytest.raises(DocumentConflict, match="does not match input text"):
        ingest(conn, b"x", raw_artifact_id="art_original")
    original = ingest(conn, raw, raw_artifact_id="art_original")
    one = original["version_id"]
    assert tuple(conn.execute("SELECT raw_artifact_id, raw_sha256 FROM doc_versions").fetchone()) == (
        "art_original", digest(raw),
    )
    hold_version(conn, one, "saved-ref", "citation")
    hold_version(conn, one, "saved-ref", "citation")
    assert conn.execute("SELECT count(*) FROM doc_version_holds").fetchone()[0] == 1
    two = ingest(conn, "# chapter\nnew edition\n")["version_id"]
    for version in (one, two):
        with pytest.raises(sqlite3.IntegrityError, match="document version is held"), conn:
            conn.execute("DELETE FROM doc_versions WHERE version_id = ?", (version,))
    with pytest.raises(sqlite3.IntegrityError, match="held by a document version"), conn:
        conn.execute("DELETE FROM artifact_holds WHERE artifact_id = 'art_original'")
    with pytest.raises(sqlite3.IntegrityError, match="artifact is held"), conn:
        conn.execute("DELETE FROM artifacts WHERE id = 'art_original'")
    assert referenced_blobs(conn) == {digest(b""), digest(b"old edition\n"), digest(b"new edition\n")}
    release_version(conn, one, "saved-ref")
    release_version(conn, one, "saved-ref")
    assert digest(b"old edition\n") in referenced_blobs(conn)  # retained history is still durable


def test_publication_is_atomic_inside_existing_transaction(conn):
    ingest(conn, "first")
    before = tuple(conn.execute("SELECT document_id, head_version_id FROM documents").fetchone())
    conn.execute("BEGIN IMMEDIATE")

    def fail(tx, version, previous):
        assert previous == before[1] and manifest(tx, version)
        raise RuntimeError("projection refused")

    with pytest.raises(RuntimeError, match="projection refused"):
        ingest(conn, "second", on_version_published=fail)
    assert conn.in_transaction
    assert resolve_head(conn, before[0]) == before[1]
    assert conn.execute("SELECT count(*) FROM packs").fetchone()[0] == 1
    retried = ingest(conn, "second")  # reuse the installed but unpublished file
    assert resolve_head(conn, before[0]) == retried["version_id"]
    conn.rollback()
    assert resolve_head(conn, before[0]) == before[1]
    with pytest.raises(DocumentNotFound):
        manifest(conn, retried["version_id"])


def test_missing_codec_leaves_schema_and_raw_artifact_access_intact(conn, monkeypatch):
    real_import = builtins.__import__

    def missing_codec(name, *args, **kwargs):
        if name == "khonliang_bus.docindex":
            raise ModuleNotFoundError(name, name=name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", missing_codec)
    with pytest.raises(DocumentUnavailable, match="docindex"):
        ingest_text(conn, project="research", owner="lab", title="x", text="x", media_type="text/plain")
    assert conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM documents").fetchone()[0] == 0
