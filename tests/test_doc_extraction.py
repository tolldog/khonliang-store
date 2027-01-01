import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from tests.test_blob_core import REGISTRATION, blob_agent, make_pdf

pytestmark = pytest.mark.asyncio


async def test_paged_extraction_union_search_retry_and_pinned_citation(blob_agent):
    harness, root, _ = blob_agent
    path = make_pdf(root / "ledger.pdf", 25)
    registered = await harness.call("blob_put", {
        **REGISTRATION, "path": str(path), "source_locator": "ledger:1912",
    })
    recipe = {"blob_id": registered["blob_id"], "extractor": "regional-ocr", "extractor_version": "1"}
    pages = [{"page_no": n, "text": f"# Transcribed record {n}\nRecord from page {n}.", "needs_review": False}
             for n in range(1, 26)]
    pages[22].update(text="## hand-drawn mark\nThe settlement is called Riverbend.", confidence=0.84,
                     needs_review=True, script_hint="Latn", review_reason="faded")
    first = await harness.call("doc_publish_extraction", {**recipe, "model": "model-a", "pages": pages[:20]})
    assert first["created"] and len(first["sections"]) == 20
    cached = await harness.call("doc_extraction_get", {**recipe, "pages": [20, 23]})
    assert [page["page_no"] for page in cached["pages"]] == [20]
    missing = await harness.call("doc_extraction_get", {**recipe, "pages": [23]})
    assert missing["error"]["code"] == "not_found"

    second = await harness.call("doc_publish_extraction", {**recipe, "model": "model-a", "pages": pages[20:]})
    assert second["created"] and second["version_id"] != first["version_id"]
    assert [page["page_no"] for page in second["sections"]] == list(range(1, 26))
    assert second["sections"][22]["body_hash"] == hashlib.sha256(pages[22]["text"].encode()).hexdigest()
    complete = await harness.call("doc_extraction_get", recipe)
    assert complete["version_id"] == second["version_id"]
    assert [page["text"] for page in complete["pages"]] == [page["text"] for page in pages]
    assert complete["pages"][22] == {**pages[22], "model": "model-a"}
    repeated = await harness.call("doc_publish_extraction", {**recipe, "model": "model-a", "pages": pages[20:]})
    assert repeated == {**second, "created": False}

    metadata = await harness.call("blob_metadata", {"blob_id": registered["blob_id"]})
    assert [(item["version_id"], item["pages"], item["needs_review_pages"]) for item in metadata["extractions"]] == [
        (second["version_id"], 25, 1),
    ]
    search = await harness.call("blob_search", {"project": "archive", "query": "Riverbend"})
    hit, = search["hits"]
    assert hit["page"] == 23 and hit["version_id"] == second["version_id"]
    cite = {"mode": "cite", "version_id": second["version_id"],
            "body_hash": second["sections"][22]["body_hash"],
            "anchor": {"version": 1, "exact": "settlement is called Riverbend", "prefix": "The ",
                       "suffix": ".", "offset_hint": None}}
    evidence = await harness.call("artifact_excerpt", cite)
    assert evidence["exact"] == "settlement is called Riverbend"
    assert evidence["handle"]["heading_path"] == [{"label": "Page 23", "level": 1, "ordinal": 1}]
    assert evidence["source_locator"] == "ledger:1912"

    replacement = await harness.call("doc_publish_extraction", {
        **recipe, "model": "model-a", "pages": [{**pages[22], "text": "Corrected spelling: Riverbank."}],
    })
    assert replacement["created"] and len(replacement["sections"]) == 25
    assert (await harness.call("blob_search", {"query": "Riverbend"}))["hits"] == []
    assert await harness.call("artifact_excerpt", cite) == evidence
    version_location = await harness.call("blob_locate", {
        "blob_id": registered["blob_id"], "version_id": second["version_id"],
    })
    assert version_location["document_id"] == registered["document_id"]


async def test_pinned_extraction_does_not_reuse_pages_from_previous_raw_digest(blob_agent):
    harness, root, db = blob_agent
    path_a = make_pdf(root / "older.pdf", 2)
    path_b = make_pdf(root / "newer.pdf", 3)
    original = await harness.call("blob_put", {**REGISTRATION, "path": str(path_a), "source_locator": "ledger:1"})
    conflict = await harness.call("blob_put", {**REGISTRATION, "path": str(path_b), "source_locator": "ledger:1"})
    assert conflict["error"]["code"] == "conflict"
    replacement = await harness.call("blob_put", {**REGISTRATION, "path": str(path_b), "source_locator": "ledger:2"})

    doc_id = original["document_id"]
    recipe = {"document_id": doc_id, "extractor": "regional-ocr", "extractor_version": "1"}
    raw = await harness.call("artifact_excerpt", {"mode": "outline", "document_id": doc_id})
    old_pin = raw["version_id"]
    first = await harness.call("doc_publish_extraction", {
        **recipe, "version_id": old_pin, "model": "model-a",
        "pages": [{"page_no": 1, "text": "Text from the old PDF.", "needs_review": False}],
    })
    assert first["created"]
    cached = await harness.call("doc_extraction_get", {**recipe, "version_id": old_pin})
    assert cached["pages"][0]["text"] == "Text from the old PDF."

    # Registration replacement is not exposed by blob_put. Establish a new
    # raw head directly so retained OCR and new bytes share a single lineage.
    new_pin = "ver_000000000000000000000001"
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute(
            """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256, extractor,
                                        extractor_version, source_locator, created_at)
               SELECT ?, document_id, tree_hash, ?, extractor, extractor_version, source_locator, created_at
               FROM doc_versions WHERE version_id = ?""", (new_pin, replacement["sha256"], old_pin),
        )
        conn.execute("UPDATE blob_registrations SET body_hash = ? WHERE document_id = ?",
                     (replacement["sha256"], doc_id))
        conn.execute("UPDATE documents SET head_version_id = ? WHERE document_id = ?", (new_pin, doc_id))

    assert (await harness.call("doc_extraction_get", {**recipe, "version_id": old_pin}))["error"]["code"] == "not_found"
    assert (await harness.call("doc_extraction_get", {**recipe, "version_id": new_pin}))["error"]["code"] == "not_found"
    detail = await harness.call("blob_metadata", {"blob_id": replacement["blob_id"]})
    assert detail["extractions"] == []

    second = await harness.call("doc_publish_extraction", {
        **recipe, "version_id": new_pin, "model": "model-a",
        "pages": [{"page_no": 3, "text": "Text from the new PDF.", "needs_review": False}],
    })
    assert second["created"] and [section["page_no"] for section in second["sections"]] == [3]
    cached = await harness.call("doc_extraction_get", {**recipe, "version_id": new_pin})
    assert [(page["page_no"], page["text"]) for page in cached["pages"]] == [(3, "Text from the new PDF.")]


async def test_gc_reclaims_unreferenced_ocr_pack_after_grace(blob_agent):
    harness, root, db = blob_agent
    path = make_pdf(root / "batch.pdf", 2)
    put = await harness.call("blob_put", {**REGISTRATION, "path": str(path)})
    other = await harness.call("blob_link", {**REGISTRATION, "blob_id": put["blob_id"], "owner": "other"})
    recipe = {"extractor": "regional-ocr", "extractor_version": "1", "model": "model-a"}
    shared = {"page_no": 1, "text": "Shared OCR text", "needs_review": False}
    unique = {"page_no": 2, "text": "Unique OCR text", "needs_review": False}
    first = await harness.call("doc_publish_extraction", {
        **recipe, "document_id": put["document_id"], "pages": [shared, unique],
    })
    second = await harness.call("doc_publish_extraction", {
        **recipe, "document_id": other["document_id"], "pages": [shared],
    })
    assert first["sections"][0]["body_hash"] == second["sections"][0]["body_hash"]
    text_hashes = {section["body_hash"] for section in first["sections"]}
    with closing(sqlite3.connect(db)) as conn:
        pack, = conn.execute(
            "SELECT path_or_uri FROM blob_locations JOIN packs USING(pack_key) WHERE body_hash = ?",
            (first["sections"][1]["body_hash"],),
        ).fetchone()
        assert (await harness.call("blob_unlink", {"document_id": put["document_id"]}))["refcount"] == 1
        sweep = await harness.call("blob_gc", {"dry_run": False, "grace_seconds": 0})
        assert not sweep.get("section_deleted") and Path(pack).exists()
        cached = await harness.call("doc_extraction_get", {
            "document_id": other["document_id"], "extractor": "regional-ocr", "extractor_version": "1",
        })
        assert cached["pages"][0]["text"] == shared["text"]

        assert (await harness.call("blob_unlink", {"document_id": other["document_id"]}))["refcount"] == 0
        assert not (await harness.call("blob_gc", {"dry_run": False})).get("section_deleted")
        assert Path(pack).exists()
        with conn:
            conn.execute("UPDATE blobs SET orphaned_at = orphaned_at - 604801 WHERE media_json IS NULL")
        dry = await harness.call("blob_gc", {})
        assert {item["body_hash"] for item in dry["section_candidates"]} == text_hashes
        assert dry["section_deleted"] == [] and Path(pack).exists()
        swept = await harness.call("blob_gc", {"dry_run": False})
        assert {item["body_hash"] for item in swept["section_deleted"]} == text_hashes
        assert not Path(pack).exists()
        assert conn.execute("SELECT body_hash FROM blobs").fetchall() == [(put["sha256"],)]
