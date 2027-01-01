import hashlib
import json
import os
import sqlite3
import struct
from contextlib import closing
from pathlib import Path

import pytest

from store.docs import PackIntegrityError, TierUnavailable
from store.docs.packs import read_footer, write_pack
from store.docs.placement import LocalTier, Pack
from store.docs.storage import ingest_text, manifest, read_body, rebuild_index_from_packs
from store.local_store import _SCHEMA
from store.schema import migrate


def digest(data):
    return hashlib.sha256(data).hexdigest()


def test_streamed_body_has_identical_pack_and_checks_digest(tmp_path):
    data = (b"page-data\x00" * 200_000) + b"final"
    source = tmp_path / "body"
    source.write_bytes(data)
    by_path, entries = write_pack(tmp_path, {digest(data): source})
    by_bytes, _ = write_pack(tmp_path, {digest(data): data})
    assert by_path == by_bytes
    assert read_footer(by_path) == entries
    assert LocalTier().read_range(by_path, entries[0].offset, entries[0].length) == data
    with pytest.raises(PackIntegrityError, match="SHA-256 mismatch"):
        write_pack(tmp_path, {digest(b"other body"): source})


def test_pack_layout_and_exact_ranges(tmp_path, monkeypatch):
    bodies = {digest(b""): b"", digest(b"hello"): b"hello", digest(b"world!"): b"world!"}
    pack, entries = write_pack(tmp_path, bodies)
    raw = Path(pack.path_or_uri).read_bytes()
    assert pack.key == digest(raw) and pack.size == len(raw)
    assert pack.footer_offset == raw.index(b"{") == 11
    assert raw[:11] == b"helloworld!"
    assert struct.unpack(">Q", raw[-8:])[0] == len(raw) - pack.footer_offset - 8
    assert json.loads(raw[pack.footer_offset:-8]) == {
        "version": 1,
        "entries": [{"body_hash": key, "offset": offset, "length": len(body)}
                    for (key, body), offset in zip(bodies.items(), (0, 0, 5))],
    }
    assert read_footer(pack) == entries

    real_pread = os.pread
    calls = []

    def pread(fd, length, offset):
        calls.append((length, offset))
        return real_pread(fd, length, offset)

    monkeypatch.setattr(os, "pread", pread)
    tier = LocalTier()
    assert [tier.read_range(pack, entry.offset, entry.length) for entry in entries] == list(bodies.values())
    assert calls == [(0, 0), (5, 0), (6, 5)]
    with pytest.raises(PackIntegrityError, match="invalid range"):
        tier.read_range(pack, pack.size, 1)
    with pytest.raises(PackIntegrityError, match="short read"):
        tier.read_range(Pack(pack.key, pack.path_or_uri, pack.size + 1, 11), pack.size, 1)
    assert sorted(Path(pack.path_or_uri).parent.iterdir()) == [Path(pack.path_or_uri)]


def test_failed_rename_leaves_no_partial_pack(tmp_path, monkeypatch):
    def fail(*args):
        raise OSError("rename failed")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(TierUnavailable, match="cannot install"):
        write_pack(tmp_path, {digest(b"abc"): b"abc"})
    assert not list((tmp_path / "doc-packs").iterdir())


def test_footer_rejects_bad_trailer_and_range(tmp_path):
    pack, _ = write_pack(tmp_path, {digest(b"abc"): b"abc"})
    path = Path(pack.path_or_uri)
    raw = path.read_bytes()
    path.write_bytes(raw[:-8] + b"\xff" * 8)
    with pytest.raises(PackIntegrityError, match="invalid trailer"):
        read_footer(pack)
    footer = json.dumps({"version": 1, "entries": [{"body_hash": digest(b"abc"), "offset": 1, "length": 2}]}).encode()
    raw = b"abc" + footer + struct.pack(">Q", len(footer))
    path.write_bytes(raw)
    with pytest.raises(PackIntegrityError, match="invalid footer"):
        read_footer(Pack(digest(raw), str(path), len(raw), 3))


@pytest.fixture
def indexed(tmp_path):
    pytest.importorskip("khonliang_bus.docindex")
    with closing(sqlite3.connect(tmp_path / "store.db")) as conn:
        conn.executescript(_SCHEMA)
        migrate(conn)
        options = dict(project="p", owner="a", title="doc", media_type="text/markdown", source_locator="same")
        one = ingest_text(conn, text="preface\n# section\nold\n", **options)
        two = ingest_text(conn, text="preface\n# section\nnew\n", **options)
        yield conn, tmp_path, one, two


def test_corrupt_body_raises_typed_integrity_and_rebuild_rolls_back(indexed):
    conn, directory, _, two = indexed
    entry = manifest(conn, two["version_id"])[1]
    key = entry["body_hash"]
    path, offset = conn.execute(
        "SELECT path_or_uri, offset FROM blob_locations JOIN packs USING (pack_key) WHERE body_hash = ?", (key,),
    ).fetchone()
    with open(path, "r+b") as pack:
        pack.seek(offset)
        pack.write(b"!")
    with pytest.raises(PackIntegrityError, match="SHA-256 mismatch") as failure:
        read_body(conn, key)
    assert failure.value.code == "integrity"
    assert read_body(conn, digest(b"preface\n")) == b"preface\n"
    live = conn.execute("SELECT * FROM blob_locations ORDER BY body_hash").fetchall()
    with pytest.raises(PackIntegrityError, match="SHA-256 mismatch"):
        rebuild_index_from_packs(conn, directory)
    assert conn.execute("SELECT * FROM blob_locations ORDER BY body_hash").fetchall() == live


def test_footer_rebuild_matches_live_locations_and_ignores_unpublished_files(indexed):
    conn, directory, first, second = indexed
    live = conn.execute("SELECT * FROM blob_locations ORDER BY body_hash").fetchall()
    orphan, _ = write_pack(directory, {digest(b"orphan"): b"orphan"})
    assert Path(orphan.path_or_uri).is_file()
    with conn:
        conn.execute("DELETE FROM blob_locations")
    assert rebuild_index_from_packs(conn, directory) == len(live) == 3
    assert conn.execute("SELECT * FROM blob_locations ORDER BY body_hash").fetchall() == live
    assert read_body(conn, manifest(conn, first["version_id"])[1]["body_hash"]) == b"old\n"
    assert read_body(conn, manifest(conn, second["version_id"])[1]["body_hash"]) == b"new\n"
