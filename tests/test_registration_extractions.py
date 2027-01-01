import sqlite3
from contextlib import closing

import pytest

from store.docs.search import deactivate_version, search_blobs
from tests.test_blob_core import REGISTRATION, blob_agent, make_pdf

pytestmark = pytest.mark.asyncio

RECIPE = {"extractor": "regional-ocr", "extractor_version": "1"}


async def publish(harness, document, *pages, recipe=RECIPE):
    return await harness.call("doc_publish_extraction", {
        **recipe, "document_id": document["document_id"], "model": "ocr-a", "pages": list(pages),
    })


async def extraction(harness, document, recipe=RECIPE):
    return await harness.call("doc_extraction_get", {**recipe, "document_id": document["document_id"]})


async def test_shared_ocr_fuzzy_search_pins_and_new_registrations(blob_agent):
    harness, root, db = blob_agent
    path = make_pdf(root / "ledger.pdf", 2)
    first = await harness.call("blob_put", {
        **REGISTRATION, "path": str(path), "project": "family_tree", "source_locator": "upload:1",
    })
    second = await harness.call("blob_link", {
        **REGISTRATION, "blob_id": first["blob_id"], "project": "family-tree", "source_locator": "archive:9",
    })
    page = {"page_no": 1, "text": "Rev. Philip Hay", "needs_review": True,
            "low_confidence_words": [{"text": "Hay", "prob": 0.32, "start": 12, "end": 15, "alternatives": ["Hoy"]}]}
    version_a = await publish(harness, first, page)
    version_b = await extraction(harness, second)
    assert version_a["version_id"] != version_b["version_id"]
    assert version_a["sections"] == version_b["sections"]
    assert version_b["pages"][0]["low_confidence_words"] == page["low_confidence_words"]
    blob_cached = await harness.call("doc_extraction_get", {**RECIPE, "blob_id": first["blob_id"]})
    assert blob_cached["version_id"] == version_a["version_id"]

    hit, = (await harness.call("blob_search", {"query": "Hoy", "fuzzy": True, "project": "family-tree"}))["hits"]
    assert (hit["document_id"], hit["version_id"], hit["page"], hit["matched_terms"]) == (
        second["document_id"], version_b["version_id"], 1, ["Hay"],
    )
    unfiltered = await harness.call("blob_search", {"query": "Hay", "limit": 1})
    only, = unfiltered["hits"]
    assert not unfiltered["truncated"]
    assert (only["document_id"], only["version_id"], only["registrations"]) == (
        first["document_id"], version_a["version_id"], 2,
    )
    indexed = await harness.call("artifact_grep", {"mode": "indexed", "query": "Hay", "project": "family-tree"})
    assert [result["handle"]["version_id"] for result in indexed["hits"]] == [version_b["version_id"]]

    continued = await publish(harness, second, {"page_no": 2, "text": "Appendix of the record", "needs_review": False})
    assert [item["page_no"] for item in continued["sections"]] == [1, 2]
    assert (await extraction(harness, first))["sections"] == continued["sections"]
    for version, locator, document in ((version_a, "upload:1", first), (version_b, "archive:9", second)):
        cite = await harness.call("artifact_excerpt", {
            "mode": "cite", "version_id": version["version_id"], "body_hash": version["sections"][0]["body_hash"],
            "anchor": {"version": 1, "exact": "Philip Hay", "prefix": "Rev. ", "suffix": "", "offset_hint": None},
        })
        assert cite["exact"] == "Philip Hay" and cite["source_locator"] == locator
        assert cite["handle"]["document_id"] == document["document_id"]

    next_recipe = {**RECIPE, "extractor_version": "2"}
    updated = await publish(harness, second, {**page, "text": "Rev. Philip Hoy"}, recipe=next_recipe)
    assert updated["created"]
    third = await harness.call("blob_put", {**REGISTRATION, "path": str(path), "project": "another-project"})
    fourth = await harness.call("blob_link", {**REGISTRATION, "blob_id": first["blob_id"], "project": "last-project"})
    for registration, project in ((third, "another-project"), (fourth, "last-project")):
        assert (await extraction(harness, registration))["sections"] == continued["sections"]
        inherited = await extraction(harness, registration, next_recipe)
        assert inherited["version_id"] != updated["version_id"] and inherited["sections"] == updated["sections"]
        head, = (await harness.call("blob_search", {"query": "Hoy", "project": project}))["hits"]
        assert head["version_id"] == inherited["version_id"]
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT count(*) FROM blobs").fetchone() == (4,)


async def test_backfill_repairs_legacy_registrations_and_dry_run_does_not_publish(blob_agent):
    harness, root, db = blob_agent
    path = make_pdf(root / "ledger.pdf")
    first = await harness.call("blob_put", {**REGISTRATION, "project": "original", "path": str(path)})
    second = await harness.call("blob_link", {**REGISTRATION, "project": "legacy", "blob_id": first["blob_id"]})
    result = await publish(harness, first, {"page_no": 1, "text": "Ledger entry", "needs_review": False})
    local = await extraction(harness, second)
    # Restore the exact legacy shape: a raw head and no OCR binding on the sibling.
    with closing(sqlite3.connect(db)) as conn, conn:
        deactivate_version(conn, local["version_id"])
        conn.execute(
            """UPDATE documents SET head_version_id = (
                   SELECT version_id FROM doc_versions WHERE document_id = ? AND extractor = 'raw')
               WHERE document_id = ?""", (second["document_id"], second["document_id"]),
        )
        conn.execute("DELETE FROM doc_search_rows WHERE version_id = ?", (local["version_id"],))
        conn.execute("DELETE FROM doc_sections WHERE version_id = ?", (local["version_id"],))
        conn.execute("DELETE FROM doc_versions WHERE version_id = ?", (local["version_id"],))
    action = {"action": "backfill_registration_extractions"}
    query = {"query": "Ledger", "project": "legacy"}
    plan = await harness.call("store_maintenance", action)
    assert plan == {"dry_run": True, "registrations_updated": 1, "versions_created": 1}
    assert (await harness.call("blob_search", query))["hits"] == []
    applied = await harness.call("store_maintenance", {**action, "dry_run": False})
    assert applied == {**plan, "dry_run": False}
    hit, = (await harness.call("blob_search", query))["hits"]
    assert (hit["document_id"], hit["page"]) == (second["document_id"], 1)
    assert (await extraction(harness, second))["sections"] == result["sections"]
    assert (await extraction(harness, first))["version_id"] == result["version_id"]
    assert (await harness.call("store_maintenance", action))["registrations_updated"] == 0


async def test_low_confidence_word_validation_and_truncated_word_spans(blob_agent):
    harness, root, _ = blob_agent
    registered = await harness.call("blob_put", {**REGISTRATION, "path": str(make_pdf(root / "notes.pdf"))})
    page = {"page_no": 1, "text": "ö" * 70, "needs_review": True}
    valid = {"text": "ö" * 64, "prob": 0.2, "start": 0, "end": 70, "alternatives": ["o" * 64]}
    for invalid in (
        None, [valid] * 51, [{**valid, "prob": True}], [{**valid, "prob": 1.1}],
        [{**valid, "start": False}], [{**valid, "end": 71}], [{**valid, "text": ""}], [{**valid, "text": "x" * 65}],
        [{**valid, "alternatives": ["a"] * 6}], [{**valid, "alternatives": ["a" * 65]}],
        [{**valid, "extra": 1}],
    ):
        rejected = await publish(harness, registered, {**page, "low_confidence_words": invalid})
        assert rejected["error"]["code"] == "invalid"
    assert (await extraction(harness, registered))["error"]["code"] == "not_found"
    published = await publish(harness, registered, {**page, "low_confidence_words": [valid]})
    assert published["created"]
    cached = await extraction(harness, registered)
    assert cached["pages"][0]["low_confidence_words"] == [valid]


async def test_page_deduplication_uses_one_fts_scan_for_many_registrations(blob_agent):
    harness, root, db = blob_agent
    first = await harness.call("blob_put", {
        **REGISTRATION, "path": str(make_pdf(root / "large-ledger.pdf", 60)),
    })
    for number in range(19):
        linked = await harness.call("blob_link", {
            **REGISTRATION, "blob_id": first["blob_id"], "owner": f"reader-{number}",
        })
        assert linked["registration_created"]
    result = await publish(harness, first, *(
        {"page_no": number, "text": "Ledger entry", "needs_review": False} for number in range(1, 61)
    ))
    assert len(result["sections"]) == 60

    statements = []
    with closing(sqlite3.connect(db)) as conn:
        conn.set_trace_callback(statements.append)
        page = search_blobs(conn, query="Ledger", limit=40)
        conn.set_trace_callback(None)
        assert page["truncated"] and len(page["hits"]) == 40
        assert all(hit["document_id"] == first["document_id"] and hit["registrations"] == 20 for hit in page["hits"])
        rest = search_blobs(conn, query="Ledger", limit=40, cursor=page["next_cursor"])
        assert not rest["truncated"] and len(rest["hits"]) == 20
        assert {hit["page"] for hit in (*page["hits"], *rest["hits"])} == set(range(1, 61))

        match, = [sql for sql in statements if "JOIN doc_fts" in sql and "MATCH" in sql]
        details = [detail for _, _, _, detail in conn.execute("EXPLAIN QUERY PLAN " + match)]
        assert sum("DOC_FTS VIRTUAL TABLE" in detail.upper() for detail in details) == 1
        assert not any("CORRELATED" in detail.upper() for detail in details)
        assert sum("SELECT count(*) FROM blob_registrations" in sql for sql in statements) == 1
