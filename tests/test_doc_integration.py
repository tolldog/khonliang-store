"""End-to-end storage v1 through the store skills with the REAL document storage (no fakes).

Ingest -> indexed search -> outline -> one section -> verified citation; a second version
moves the head while a citation pinned to the first version still verifies.
"""
import pytest

pytest.importorskip("khonliang_bus.docindex")
pytest_asyncio = pytest.importorskip("pytest_asyncio")

DOC_V1 = (
    "# Storage\r\nPapers are stored once.\r\n\n"
    "## Citations\nA citation pins the exact version it quotes.\n\n"
    "## Search\nFTS5 ranks sections by heading path and body.\n"
)
DOC_V2 = DOC_V1.replace("FTS5 ranks sections", "FTS5 ranks matching sections")


@pytest_asyncio.fixture
async def store_agent(tmp_path):
    from khonliang_bus.testing import AgentTestHarness
    from store.agent import StoreAgent
    from store.local_store import LocalArtifactStore

    local = LocalArtifactStore(str(tmp_path / "artifacts.db"))
    harness = AgentTestHarness(StoreAgent)
    fallback = harness.agent.set_backend(local)
    try:
        yield harness
    finally:
        await harness.agent.shutdown()
        await fallback.close()


def _create(text, key):
    return {"kind": "paper", "title": "Notes", "content": text, "producer": "researcher",
            "idempotency_key": key,
            "document": {"project": "khonliang", "owner": "researcher", "title": "Notes",
                         "media_type": "text/markdown", "legacy_id": "entry-1"}}


@pytest.mark.asyncio
async def test_real_storage_round_trip_and_pinned_citation(store_agent):
    v1 = await store_agent.call("artifact_create", _create(DOC_V1, "v1"))
    doc_id, ver1 = v1["document_id"], v1["version_id"]

    hits = await store_agent.call("artifact_grep", {"mode": "indexed", "query": "citation",
                                                    "project": "khonliang", "limit": 3,
                                                    "budget_chars": 2000})
    assert "error" not in hits, hits
    top = hits["hits"][0] if "hits" in hits else hits["results"][0]
    assert top["handle"]["document_id"] == doc_id

    outline = await store_agent.call("artifact_excerpt", {"mode": "outline", "project": "khonliang",
                                                          "document_id": doc_id, "budget_chars": 2000})
    assert "error" not in outline, outline
    assert "pins the exact version" not in str(outline)  # outline carries no bodies

    section = await store_agent.call("artifact_excerpt", {"mode": "section", "project": "khonliang",
                                                          "version_id": ver1,
                                                          "body_hash": top["handle"]["body_hash"],
                                                          "budget_chars": 2000})
    assert "error" not in section, section
    assert "pins the exact version" in str(section)
    assert "FTS5 ranks" not in str(section)  # only the selected section
    anchor = {"version": 1, "exact": "pins the exact version", "prefix": "A citation ",
              "suffix": " it quotes", "offset_hint": None}
    cite = {"mode": "cite", "project": "khonliang", "version_id": ver1,
            "body_hash": top["handle"]["body_hash"], "anchor": anchor, "budget_chars": 2000}
    first = await store_agent.call("artifact_excerpt", cite)
    assert "error" not in first, first

    v2 = await store_agent.call("artifact_create", _create(DOC_V2, "v2"))
    assert v2["document_id"] == doc_id and v2["version_id"] != ver1

    pinned = await store_agent.call("artifact_excerpt", cite)  # still verifies against v1
    assert "error" not in pinned, pinned
    assert "pins the exact version" in str(pinned)
