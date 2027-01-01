import pytest

from tests.test_blob_core import REGISTRATION, blob_agent, make_pdf

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("skill", ["artifact_grep", "blob_search"])
async def test_fuzzy_search_finds_ocr_names_and_ranks_coverage_then_exact(blob_agent, skill):
    harness, root, _ = blob_agent
    registered = await harness.call("blob_put", {**REGISTRATION, "path": str(make_pdf(root / "notes.pdf", 3))})
    recipe = {"document_id": registered["document_id"], "extractor": "ocr", "extractor_version": "1",
              "model": "synthetic"}

    async def publish(*pages):
        result = await harness.call("doc_publish_extraction", {
            **recipe, "pages": [{"page_no": page, "text": text, "needs_review": False} for page, text in pages],
        })
        assert result["created"]

    def page_of(hit):
        if skill == "blob_search":
            return hit["page"]
        return int(hit["handle"]["heading_path"][-1]["label"].removeprefix("Page "))

    async def search(query, *, fuzzy=None):
        scope = {"mode": "indexed", "document_id": registered["document_id"]} if skill == "artifact_grep" else {
            "project": REGISTRATION["project"],
        }
        if fuzzy is not None:
            scope["fuzzy"] = fuzzy
        response = await harness.call(skill, {**scope, "query": query})
        return response["hits"]

    await publish((1, "Rev. Philip Hay"), (2, "hay " * 80))
    assert await search("Hoy") == []
    fuzzy = await search("Hoy", fuzzy=True)
    match = next(hit for hit in fuzzy if page_of(hit) == 1)
    assert match["matched_terms"] == ["Hay"] and match["match"] == "ocr_variant"

    ranked = await search("Philip Hoy", fuzzy=True)
    assert [page_of(hit) for hit in ranked] == [1, 2]
    assert ranked[0]["matched_terms"] == ["Philip", "Hay"]

    await publish((3, "Rev. Philip Hoy"))
    ranked = await search("Philip Hoy", fuzzy=True)
    assert [page_of(hit) for hit in ranked] == [3, 1, 2]
    assert ranked[0]["matched_terms"] == ["Philip", "Hoy"] and ranked[0]["match"] == "exact"
    literal = await search('"Philip Hoy"', fuzzy=False)
    assert [page_of(hit) for hit in literal] == [3] and "matched_terms" not in literal[0]


async def test_fuzzy_variant_cap_excludes_a_late_single_substitution(blob_agent):
    harness, root, _ = blob_agent
    path = make_pdf(root / "long-name.pdf", 2)
    registered = await harness.call("blob_put", {**REGISTRATION, "path": str(path)})
    text = "a" * 40
    # Each 'a' has four substitutions: keep the 64th and omit the 65th.
    kept = text[:15] + "i" + text[16:]
    capped = text[:16] + "o" + text[17:]
    published = await harness.call("doc_publish_extraction", {
        "document_id": registered["document_id"], "extractor": "ocr", "extractor_version": "1", "model": "synthetic",
        "pages": [{"page_no": number, "text": body, "needs_review": False}
                  for number, body in enumerate((kept, capped), 1)],
    })
    assert published["created"]
    result = await harness.call("blob_search", {"query": text, "fuzzy": True})
    assert [(hit["page"], hit["matched_terms"]) for hit in result["hits"]] == [(1, [kept])]
