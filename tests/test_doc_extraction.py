import hashlib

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
