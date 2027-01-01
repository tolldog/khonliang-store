import pytest
from PIL import Image

from tests.test_blob_core import REGISTRATION, blob_agent

pytestmark = pytest.mark.asyncio


async def test_derived_search_matches_source_registration_filters_and_preserves_ocr(blob_agent):
    harness, root, _ = blob_agent
    path = root / "town.png"
    Image.new("RGB", (32, 32), "steelblue").save(path)
    photo = await harness.call("blob_put", {
        **REGISTRATION, "path": str(path), "project": "archives", "kind": "photo",
        "metadata": {"collection": "town"},
    })
    blob_id = photo["blob_id"]
    sibling = await harness.call("blob_link", {
        **REGISTRATION, "blob_id": blob_id, "project": "library", "kind": "scan",
        "metadata": {"collection": "book"},
    })
    assert sibling["registration_created"]
    ocr = await harness.call("doc_publish_extraction", {
        "document_id": photo["document_id"], "extractor": "ocr", "extractor_version": "1", "model": "local-ocr",
        "pages": [{"page_no": 1, "text": "Riverbend, 1901", "needs_review": False}],
    })
    assert ocr["created"]

    content = "# Portrait\nRev. Philip Hay in Riverbend.\n\n## In the background\nRiverbend street and rowhouses."

    async def publish(kind, locator, *, model, source_blob=None, page=None):
        metadata = {"blob_id": blob_id, "model": model, "prompt_version": "v1",
                    "sensitivity": "public", "project": "processors"}
        if source_blob is not None:
            metadata["source_blob"] = source_blob
        if page is not None:
            metadata["page"] = page
        return await harness.call("artifact_create", {
            "kind": kind, "title": "Photo text", "content": content, "producer": "researcher",
            "metadata": metadata,
            "document": {"project": "processors", "owner": "researcher", "title": "Photo text",
                         "media_type": "text/markdown", "source_locator": locator},
        })

    photo_text = await publish("photo_description", blob_id + "#photo-description-colour",
                               model="vision-a", source_blob=blob_id)
    repeat = await publish("photo_description", blob_id + "#photo-description-colour",
                            model="vision-a", source_blob=blob_id)
    assert repeat["version_id"] == photo_text["version_id"] and repeat["id"] != photo_text["id"]
    # A different recipe/kind and a locator that does not encode the source blob.
    annotation = await publish("photo_annotation", "archive-note:1", model="vision-b", source_blob=blob_id, page=1)
    unrelated = await publish("photo_description", blob_id + "#photo-description-unrelated", model="vision-z")
    assert unrelated["document_id"] != photo_text["document_id"]

    filters = {"project": "archives", "kind": "photo", "sensitivity": "private", "mime": "image/png",
               "metadata": {"collection": "town"}}
    result = await harness.call("blob_search", {"query": "Hoy", "fuzzy": True, **filters})
    hits = {hit["document_id"]: hit for hit in result["hits"]}
    assert set(hits) == {photo_text["document_id"], annotation["document_id"]}
    for doc, kind, page in ((photo_text, "photo_description", None), (annotation, "photo_annotation", 1)):
        hit = hits[doc["document_id"]]
        assert (hit["blob_id"], hit["version_id"], hit["derived_kind"], hit["page"]) == (
            blob_id, doc["version_id"], kind, page,
        )
        assert hit["kind"] == "photo" and hit["match"] == "ocr_variant" and hit["matched_terms"] == ["Hay"]
        assert "Hay" in hit["snippet"]

    for override in ({"project": "processors"}, {"kind": "photo_description"}, {"sensitivity": "public"},
                     {"mime": "image/jpeg"}, {"metadata": {"collection": "book"}}):
        result = await harness.call("blob_search", {"query": "Hay", **filters, **override})
        assert result["hits"] == []
    via_sibling = await harness.call("blob_search", {"query": "Hay", "project": "library", "kind": "scan",
                                                    "metadata": {"collection": "book"}})
    assert {hit["document_id"] for hit in via_sibling["hits"]} == set(hits)
    assert all(hit["kind"] == "scan" and hit["match"] == "exact" for hit in via_sibling["hits"])

    # Multiple matching sections and raw artifact links must not affect pagination.
    first_page = await harness.call("blob_search", {"query": "Riverbend", "limit": 1})
    assert first_page["truncated"] and len(first_page["hits"]) == 1
    rest = await harness.call("blob_search", {"query": "Riverbend", "limit": 5, "cursor": first_page["next_cursor"]})
    assert not rest["truncated"]
    results = first_page["hits"] + rest["hits"]
    assert len(results) == 3 and {hit["document_id"] for hit in results} == {photo["document_id"], *hits}
    assert all(hit["registrations"] == 2 for hit in results)
    ocr_hit, = [hit for hit in results if "derived_kind" not in hit]
    assert (ocr_hit["version_id"], ocr_hit["page"]) == (ocr["version_id"], 1)

    detail = await harness.call("blob_metadata", {"blob_id": blob_id})
    assert len(detail["derived"]) == 2
    assert {(row["document_id"], row["project"], row["version_id"], row["artifact_id"], row["kind"], row["model"])
            for row in detail["derived"]} == {
        (photo_text["document_id"], "processors", photo_text["version_id"], repeat["id"], "photo_description", "vision-a"),
        (annotation["document_id"], "processors", annotation["version_id"], annotation["id"], "photo_annotation", "vision-b"),
    }
    assert all(row["created_at"] for row in detail["derived"])
