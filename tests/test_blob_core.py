import base64
import hashlib
import ipaddress
import os
import sqlite3
import stat
from contextlib import closing
from io import BytesIO
from pathlib import Path
from urllib.parse import urlsplit

import pymupdf
import pytest
import pytest_asyncio
from khonliang_bus.testing import AgentTestHarness
from PIL import Image

from store.agent import StoreAgent
from store.docs.storage import hold_version, release_version

pytestmark = pytest.mark.asyncio

REGISTRATION = {"project": "archive", "owner": "worker", "title": "Town minutes", "kind": "pdf"}


@pytest_asyncio.fixture
async def blob_agent(tmp_path):
    (tmp_path / "allowed").mkdir()
    config = tmp_path / "config.yaml"
    config.write_text("artifacts:\n  backend: composite\nblobs:\n  allowed_roots: [allowed]\n", encoding="utf-8")
    harness = AgentTestHarness(StoreAgent, config_path=str(config))
    try:
        yield harness, tmp_path / "allowed", tmp_path / "store_artifacts.db"
    finally:
        await harness.agent.shutdown()


def make_pdf(path, pages=1):
    with pymupdf.open() as pdf:
        for number in range(1, pages + 1):
            pdf.new_page(width=180, height=220).insert_text((10, 30), f"Sample page {number}")
        pdf.save(path)
    return path


async def test_same_pdf_keeps_one_pack_and_distinct_registrations(blob_agent):
    harness, root, db = blob_agent
    path = make_pdf(root / "scan.pdf")
    data = path.read_bytes()
    one = await harness.call("blob_put", {**REGISTRATION, "path": str(path), "source_locator": "box:1",
                                          "sensitivity": "public", "metadata": {"year": 1900, "notes": ["é", True]}})
    two = await harness.call("blob_put", {**REGISTRATION, "path": str(path), "source_locator": "box:2"})
    retry = await harness.call("blob_put", {**REGISTRATION, "path": str(path), "source_locator": "box:2"})
    assert one["sha256"] == hashlib.sha256(data).hexdigest()
    assert one["blob_id"] == two["blob_id"] == "blob_" + one["sha256"][:24]
    assert one["document_id"] != two["document_id"]
    assert one["bytes_stored"] and not two["bytes_stored"] and two["registration_created"]
    assert not retry["registration_created"] and retry["document_id"] == two["document_id"]
    assert two["near_duplicates"] == []
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT body_hash, size FROM blobs").fetchall() == [(one["sha256"], len(data))]
        assert conn.execute("SELECT count(*) FROM packs").fetchone() == (1,)
        assert conn.execute("SELECT DISTINCT raw_sha256, extractor, extractor_version FROM doc_versions").fetchall() == [
            (one["sha256"], "raw", "1"),
        ]
    meta = await harness.call("blob_metadata", {"blob_id": one["blob_id"]})
    assert meta["mime"] == "application/pdf" and meta["page_count"] == 1
    assert meta["sensitivity"] == "private" and meta["page_hashes_count"] == 1
    assert {row["document_id"] for row in meta["registrations"]} == {one["document_id"], two["document_id"]}

    page = await harness.call("blob_search", {"project": "archive", "limit": 1})
    assert page["truncated"] and len(page["hits"]) == 1
    tail = await harness.call("blob_search", {"project": "archive", "limit": 1, "cursor": page["next_cursor"]})
    assert not tail["truncated"]
    assert {result["hits"][0]["document_id"] for result in (page, tail)} == {one["document_id"], two["document_id"]}
    subset = await harness.call("blob_search", {"metadata": {"notes": ["é", True]}, "sensitivity": "private"})
    assert [row["document_id"] for row in subset["hits"]] == [one["document_id"]]

    located = await harness.call("blob_locate", {"blob_id": one["blob_id"]})
    output = Path(located["path"])
    assert output == db.parent / "blob_cache" / (one["sha256"] + ".pdf")
    assert ipaddress.ip_address(urlsplit(located["url"]).hostname).is_loopback
    assert output.read_bytes() == data and stat.S_IMODE(output.stat().st_mode) == 0o440
    output.chmod(0o640)
    output.write_bytes(b"x" * len(data))
    repaired = await harness.call("blob_locate", {"document_id": two["document_id"]})
    assert repaired["document_id"] == two["document_id"] and repaired["sha256"] == one["sha256"]
    assert output.read_bytes() == data and stat.S_IMODE(output.stat().st_mode) == 0o440
    thumb = await harness.call("blob_thumbnail", {"blob_id": one["blob_id"], "max_px": 96})
    with Image.open(BytesIO(base64.b64decode(thumb["content_b64"]))) as image:
        assert image.format == "JPEG" and image.size == (thumb["width"], thumb["height"])
        assert max(image.size) == 96


async def test_reencoded_jpeg_reports_a_near_duplicate(blob_agent):
    harness, root, _ = blob_agent
    image = Image.new("L", (128, 100))
    image.putdata([250 - x for _ in range(100) for x in range(128)])
    one_path, two_path = root / "one.jpg", root / "two.jpg"
    image.save(one_path, quality=91)
    image.save(two_path, quality=75)
    one = await harness.call("blob_put", {**REGISTRATION, "kind": "photo", "path": str(one_path)})
    two = await harness.call("blob_put", {**REGISTRATION, "kind": "photo", "path": str(two_path)})
    assert one["sha256"] != two["sha256"]
    assert any(hit["blob_id"] == one["blob_id"] and hit["page"] == 1 and hit["distance"] <= 6
               for hit in two["near_duplicates"])


async def test_put_rejects_escaped_paths_and_oversized_inline_input(blob_agent):
    harness, root, _ = blob_agent
    outside = make_pdf(root.parent / "outside.pdf")
    link = root / "link.pdf"
    link.symlink_to(outside)
    for path in (outside, link):
        result = await harness.call("blob_put", {**REGISTRATION, "path": str(path)})
        assert result["error"]["code"] == "invalid"
        assert "outside blobs.allowed_roots" in result["error"]["message"]
    too_large = base64.b64encode(b"a" * (1024 * 1024 + 1)).decode()
    result = await harness.call("blob_put", {**REGISTRATION, "content_b64": too_large})
    assert result["error"]["code"] == "invalid"
    assert "content_b64" in result["error"]["message"]


async def test_gc_requires_zero_registrations_and_grace_and_respects_holds(blob_agent):
    harness, root, db = blob_agent
    path = make_pdf(root / "one.pdf")
    one = await harness.call("blob_put", {**REGISTRATION, "path": str(path)})
    blob = {"blob_id": one["blob_id"]}
    two = await harness.call("blob_link", {**REGISTRATION, **blob, "owner": "second"})
    raw = await harness.call("artifact_excerpt", {"mode": "outline", "document_id": two["document_id"]})
    doc_two = {"document_id": two["document_id"]}
    with closing(sqlite3.connect(db)) as conn:
        hold_version(conn, raw["version_id"], "archive", "retain source")
        held = await harness.call("blob_unlink", doc_two)
        assert held["error"]["code"] == "conflict"
        first_unlink = await harness.call("blob_unlink", {"document_id": one["document_id"]})
        assert first_unlink["refcount"] == 1
        assert (await harness.call("blob_gc", {"grace_seconds": 0}))["candidates"] == []
        release_version(conn, raw["version_id"], "archive")
        located = await harness.call("blob_locate", blob)
        last_unlink = await harness.call("blob_unlink", doc_two)
        assert last_unlink["refcount"] == 0
        assert (await harness.call("blob_gc", {}))["candidates"] == []
        with conn:
            pack, = conn.execute("SELECT path_or_uri FROM packs").fetchone()
            conn.execute("UPDATE blobs SET orphaned_at = orphaned_at - 604801 WHERE body_hash = ?", (one["sha256"],))
        report = await harness.call("blob_gc", {})
        assert report["dry_run"] and report["deleted"] == []
        assert [row["blob_id"] for row in report["candidates"]] == [one["blob_id"]]
        assert os.path.exists(pack) and os.path.exists(located["path"])
        swept = await harness.call("blob_gc", {"dry_run": False})
        assert swept["deleted"] == report["candidates"]
        assert not os.path.exists(pack) and not os.path.exists(located["path"])
        assert (await harness.call("blob_metadata", blob))["error"]["code"] == "not_found"
