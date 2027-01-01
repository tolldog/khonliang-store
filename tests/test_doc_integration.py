"""End-to-end storage v1 through the store skills with the REAL document storage (no fakes).

Ingest -> indexed search -> outline -> one section -> verified citation; a second version
moves the head while a citation pinned to the first version still verifies.
"""
import sqlite3
from contextlib import closing
from hashlib import sha256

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
                         "media_type": "text/markdown", "legacy_id": "entry-1", "source_locator": "paper:entry-1"}}


@pytest.mark.asyncio
async def test_real_storage_round_trip_and_pinned_citation(store_agent, tmp_path):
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

    normalized = DOC_V1.replace("\r\n", "\n")
    db_path = tmp_path / "artifacts.db"
    with closing(sqlite3.connect(db_path)) as conn:
        packs = conn.execute("SELECT pack_key, size FROM packs ORDER BY pack_key").fetchall()
        locations = conn.execute("SELECT * FROM blob_locations ORDER BY body_hash").fetchall()

    raw_revision = await store_agent.call("artifact_create", _create(normalized, "normalized"))
    assert raw_revision["document_id"] == doc_id and raw_revision["version_id"] != ver1
    normalized_id = raw_revision["version_id"]
    assert (await store_agent.call("artifact_create", _create(normalized, "normalized")))["version_id"] == normalized_id
    with closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT version_id, tree_hash, raw_artifact_id, raw_sha256 FROM doc_versions",
        ).fetchall()
        bindings = {version: (tree, artifact, digest) for version, tree, artifact, digest in rows}
        assert len(bindings) == 2
        assert bindings[ver1][0] == bindings[normalized_id][0]
        assert bindings[ver1][1:] == (v1["id"], sha256(DOC_V1.encode()).hexdigest())
        assert bindings[normalized_id][1:] == (raw_revision["id"], sha256(normalized.encode()).hexdigest())
        assert conn.execute("SELECT pack_key, size FROM packs ORDER BY pack_key").fetchall() == packs
        assert conn.execute("SELECT * FROM blob_locations ORDER BY body_hash").fetchall() == locations
        assert conn.execute("SELECT head_version_id FROM documents").fetchone() == (normalized_id,)
        assert set(conn.execute("SELECT DISTINCT version_id, active FROM doc_search_rows")) == {
            (ver1, 0), (normalized_id, 1),
        }
        assert set(conn.execute("SELECT artifact_id, holder FROM artifact_holds")) == {
            (v1["id"], f"store:doc-version:{ver1}"),
            (raw_revision["id"], f"store:doc-version:{normalized_id}"),
        }

    hits = await store_agent.call("artifact_grep", {"mode": "indexed", "query": "citation",
                                                    "document_id": doc_id, "budget_chars": 2000})
    assert hits["hits"] and {hit["handle"]["version_id"] for hit in hits["hits"]} == {normalized_id}
    pinned = await store_agent.call("artifact_excerpt", cite)
    assert pinned["handle"]["version_id"] == ver1
    assert pinned["exact"] == "pins the exact version"
    assert pinned["source_locator"] == "paper:entry-1"

    v2 = await store_agent.call("artifact_create", _create(DOC_V2, "v2"))
    assert v2["document_id"] == doc_id and v2["version_id"] != ver1

    pinned = await store_agent.call("artifact_excerpt", cite)  # still verifies against v1
    assert "error" not in pinned, pinned
    assert "pins the exact version" in str(pinned)


@pytest.mark.asyncio
async def test_idempotent_publication_without_selectors_reuses_original_binding(store_agent, tmp_path):
    request = _create(DOC_V1, "selector-free")
    del request["document"]["legacy_id"], request["document"]["source_locator"]

    published = await store_agent.call("artifact_create", request)
    replayed = await store_agent.call("artifact_create", request)
    assert replayed == published

    with closing(sqlite3.connect(tmp_path / "artifacts.db")) as conn:
        assert conn.execute("SELECT document_id, head_version_id FROM documents").fetchall() == [
            (published["document_id"], published["version_id"]),
        ]
        assert conn.execute("SELECT version_id, raw_artifact_id FROM doc_versions").fetchall() == [
            (published["version_id"], published["id"]),
        ]


@pytest.mark.asyncio
async def test_fresh_publication_reactivates_a_version_but_replay_does_not(store_agent, tmp_path):
    text_a = "# State\nfirststate\n"
    text_b = "# State\nsecondstate\n"
    request_a = _create(text_a, "a")
    request_a["hold"] = {"holder": "reader", "reason": "saved"}
    a = await store_agent.call("artifact_create", request_a)
    b = await store_agent.call("artifact_create", _create(text_b, "b"))
    doc_id = a["document_id"]
    ver_a, ver_b = a["version_id"], b["version_id"]
    assert a["created"] is True and a["republished"] is False
    assert b["document_id"] == doc_id and ver_a != ver_b

    async def hits(query):
        result = await store_agent.call("artifact_grep", {
            "mode": "indexed", "document_id": doc_id, "query": query,
        })
        return [hit["handle"]["version_id"] for hit in result["hits"]]

    with closing(sqlite3.connect(tmp_path / "artifacts.db")) as conn:
        with conn:
            conn.execute(
                """CREATE TRIGGER reject_replay_hold BEFORE INSERT ON artifact_holds
                   BEGIN SELECT RAISE(ABORT, 'replay attempted to create a hold'); END""",
            )
        assert await store_agent.call("artifact_create", request_a) == a
        assert conn.execute("SELECT head_version_id FROM documents").fetchone() == (ver_b,)
        assert await hits("secondstate") == [ver_b]
        assert await hits("firststate") == []
        assert conn.execute("SELECT count(*) FROM artifacts").fetchone() == (2,)
        with conn:
            conn.execute("DROP TRIGGER reject_replay_hold")

        packs = conn.execute("SELECT pack_key, size FROM packs ORDER BY pack_key").fetchall()
        fresh = await store_agent.call("artifact_create", _create(text_a, "fresh"))
        assert fresh["document_id"] == doc_id and fresh["version_id"] == ver_a and fresh["id"] != a["id"]
        assert fresh["created"] is False and fresh["republished"] is True
        head = conn.execute("SELECT head_version_id, updated_at FROM documents").fetchone()
        assert head[0] == ver_a
        assert await hits("firststate") == [ver_a]
        assert await hits("secondstate") == []
        assert await store_agent.call("artifact_create", _create(text_a, "fresh")) == fresh

        consecutive = await store_agent.call("artifact_create", _create(text_a, "consecutive"))
        assert consecutive["version_id"] == ver_a and consecutive["created"] is False
        assert consecutive["republished"] is False
        assert conn.execute("SELECT head_version_id, updated_at FROM documents").fetchone() == head
        assert conn.execute("SELECT pack_key, size FROM packs ORDER BY pack_key").fetchall() == packs
        assert set(conn.execute("SELECT DISTINCT version_id, active FROM doc_search_rows")) == {
            (ver_a, 1), (ver_b, 0),
        }
        a_artifacts = {a["id"], fresh["id"], consecutive["id"]}
        assert {row[0] for row in conn.execute(
            "SELECT raw_artifact_id FROM doc_version_sources WHERE version_id = ?", (ver_a,),
        )} == a_artifacts
        assert {row[0] for row in conn.execute(
            "SELECT artifact_id FROM artifact_holds WHERE holder = ?", (f"store:doc-version:{ver_a}",),
        )} == a_artifacts
        assert conn.execute("SELECT raw_artifact_id FROM doc_versions WHERE version_id = ?", (ver_a,)).fetchone() == (
            a["id"],
        )
        with pytest.raises(sqlite3.IntegrityError, match="artifact is held"), conn:
            conn.execute("DELETE FROM artifacts WHERE id = ?", (fresh["id"],))
        with pytest.raises(sqlite3.IntegrityError, match="held by a document version"), conn:
            conn.execute("DELETE FROM artifact_holds WHERE artifact_id = ?", (fresh["id"],))

        await store_agent.call("artifact_create", _create(text_b, "restore-b"))
        assert await store_agent.call("artifact_create", _create(text_a, "fresh")) == fresh
        assert await hits("secondstate") == [ver_b]
        assert await hits("firststate") == []
        # Retiring a non-head version releases all its raw sources, not just the original.
        with conn:
            conn.execute("DELETE FROM doc_versions WHERE version_id = ?", (ver_a,))
        assert conn.execute("SELECT 1 FROM doc_version_sources WHERE version_id = ?", (ver_a,)).fetchone() is None
        assert conn.execute("SELECT 1 FROM artifact_holds WHERE holder = ?", (f"store:doc-version:{ver_a}",)).fetchone() is None
