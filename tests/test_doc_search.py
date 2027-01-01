import json
import sqlite3
from dataclasses import asdict
from hashlib import sha256

import pytest
import pytest_asyncio

from store.docs import search as fts
from store.docs.retrieve import DocumentResponseError, wire_size


docindex = pytest.importorskip("khonliang_bus.docindex")


class FakeStorage:
    """Test-only metadata and verified blobs with the production storage API."""

    class DocumentError(ValueError):
        def __init__(self, code, message):
            super().__init__(message)
            self.code = code

    def __init__(self):
        self.reads = []

    @staticmethod
    def init(conn):
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS documents(document_id TEXT PRIMARY KEY, project TEXT NOT NULL, owner TEXT NOT NULL,
                title TEXT, source_locator TEXT, media_type TEXT, head_version_id TEXT,
                created_at REAL, updated_at REAL);
            CREATE TABLE IF NOT EXISTS doc_versions(version_id TEXT PRIMARY KEY, document_id TEXT, tree_hash TEXT,
                raw_artifact_id TEXT, raw_sha256 TEXT, extractor TEXT, extractor_version TEXT,
                source_locator TEXT, created_at REAL);
            CREATE TABLE IF NOT EXISTS doc_sections(version_id TEXT, ordinal INTEGER, parent_ordinal INTEGER, level INTEGER,
                heading TEXT, heading_path_json TEXT, sibling_ordinal INTEGER, body_hash TEXT,
                subtree_hash TEXT, body_bytes INTEGER, subtree_bytes INTEGER, PRIMARY KEY(version_id, ordinal));
            CREATE TABLE IF NOT EXISTS legacy_doc_ids(project TEXT, owner TEXT, id_kind TEXT, legacy_id TEXT, document_id TEXT,
                version_id TEXT, PRIMARY KEY(project, owner, id_kind, legacy_id));
            CREATE TABLE fake_bodies(body_hash TEXT PRIMARY KEY, body BLOB NOT NULL);
        """)

    def ingest_text(self, conn, *, project, owner, title, text, media_type, source_locator=None,
                    legacy=None, extractor="markdown-v1", data_dir=None, raw_artifact_id=None,
                    on_version_published=None):
        raw = text.encode("utf-8") if isinstance(text, str) else text
        if raw_artifact_id is not None:
            stored = conn.execute("SELECT content FROM artifacts WHERE id = ?", (raw_artifact_id,)).fetchone()
            assert stored is not None and stored[0].encode("utf-8") == raw
        if media_type == "text/plain":
            data = docindex.normalize_text(raw)
            digest = docindex.section_hash(data)
            sections = (docindex.MarkdownSection((), data, 0, len(data), digest, docindex.tree_hash(digest)),)
        else:
            sections = docindex.extract_markdown_sections(raw)
        root = sections[0].tree_hash
        found = None
        key = ("source", legacy) if isinstance(legacy, str) else legacy
        if key is not None:
            found = conn.execute(
                "SELECT document_id FROM legacy_doc_ids WHERE project=? AND owner=? AND id_kind=? AND legacy_id=?",
                (project, owner, *key),
            ).fetchone()
        if found is None and source_locator is not None:
            found = conn.execute(
                "SELECT document_id FROM documents WHERE project=? AND owner=? AND source_locator=?",
                (project, owner, source_locator),
            ).fetchone()
        previous = None
        if found:
            document_id = found[0]
            previous = self.resolve_head(conn, document_id)
        else:
            number = conn.execute("SELECT count(*) FROM documents").fetchone()[0] + 1
            document_id = f"doc_{number:024x}"
            conn.execute("INSERT INTO documents VALUES (?, ?, ?, ?, ?, ?, NULL, 1, 1)",
                         (document_id, project, owner, title, source_locator, media_type))
        version_id = "ver_" + sha256(f"{root}|{document_id}".encode()).hexdigest()[:24]
        created = conn.execute("SELECT 1 FROM doc_versions WHERE version_id = ?", (version_id,)).fetchone() is None
        if created:
            raw_hash = sha256(raw).hexdigest()
            conn.execute("""INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_artifact_id,
                                                     raw_sha256, extractor, extractor_version, source_locator,
                                                     created_at) VALUES (?, ?, ?, ?, ?, ?, '1', ?, 1)""",
                         (version_id, document_id, root, raw_artifact_id or f"art_{raw_hash[:12]}",
                          raw_hash, extractor, source_locator))
            paths = {section.path: ordinal for ordinal, section in enumerate(sections)}
            for ordinal, section in enumerate(sections):
                segment = section.path[-1] if section.path else None
                conn.execute("INSERT OR IGNORE INTO fake_bodies VALUES (?, ?)", (section.section_hash, section.body))
                subtree_bytes = sum(len(child.body) for child in sections if child.path[:len(section.path)] == section.path)
                conn.execute("""INSERT INTO doc_sections(version_id, ordinal, parent_ordinal, level, heading,
                                                          heading_path_json, sibling_ordinal, body_hash, subtree_hash,
                                                          body_bytes, subtree_bytes)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""", (
                    version_id, ordinal, paths[section.path[:-1]] if segment else None,
                    segment.level if segment else 0, segment.label if segment else "",
                    json.dumps([asdict(part) for part in section.path]), segment.ordinal if segment else 0,
                    section.section_hash, section.tree_hash, len(section.body), subtree_bytes,
                ))
        if version_id != previous:
            assert conn.execute("UPDATE documents SET head_version_id=? WHERE document_id=? AND head_version_id IS ?",
                                (version_id, document_id, previous)).rowcount == 1
        if key is not None:
            conn.execute("INSERT OR IGNORE INTO legacy_doc_ids VALUES (?, ?, ?, ?, ?, ?)",
                         (project, owner, *key, document_id, version_id))
        if version_id != previous and on_version_published is not None:
            on_version_published(conn, version_id, previous)
        return dict(document_id=document_id, version_id=version_id, tree_hash=root, sections=len(sections),
                    created=created, republished=not created and version_id != previous)

    def read_body(self, conn, body_hash):
        self.reads.append(body_hash)
        row = conn.execute("SELECT body FROM fake_bodies WHERE body_hash = ?", (body_hash,)).fetchone()
        if not row or sha256(row[0]).hexdigest() != body_hash:
            raise self.DocumentError("integrity", "body hash mismatch")
        return row[0]

    @staticmethod
    def manifest(conn, version_id):
        cursor = conn.execute("SELECT * FROM doc_sections WHERE version_id = ? ORDER BY ordinal", (version_id,))
        rows = [dict(zip((column[0] for column in cursor.description), row, strict=True)) for row in cursor]
        for row in rows:
            row["heading_path"] = json.loads(row.pop("heading_path_json"))
        return rows

    @staticmethod
    def resolve_head(conn, document_id):
        return conn.execute("SELECT head_version_id FROM documents WHERE document_id=?", (document_id,)).fetchone()[0]


@pytest.fixture
def storage(monkeypatch):
    import store.docs

    fake = FakeStorage()
    monkeypatch.setattr(store.docs, "storage", fake, raising=False)
    return fake


@pytest.fixture
def conn(storage):
    db = sqlite3.connect(":memory:")
    storage.init(db)
    try:
        yield db
    finally:
        db.close()


def publish(conn, storage, text, *, project="project", locator="local", title="Doc"):
    with conn:
        return storage.ingest_text(conn, project=project, owner="researcher", title=title, text=text,
                                   media_type="text/markdown", source_locator=locator, on_version_published=fts.index_version)


def test_ranked_fts_heading_weight_unicode_stable_scope(conn, storage):
    heading = publish(conn, storage, "# Résumé\notherword\n", locator="heading")
    body = publish(conn, storage, "# Otherword\nrésumé\n", locator="body")
    tied = publish(conn, storage, "# Otherword\nRésumé\n", locator="tie")
    publish(conn, storage, "# Résumé résumé résumé\nprivate résumé résumé\n", project="foreign")
    storage.reads.clear()
    result = fts.search(conn, "resume", project="project", limit=3)
    assert not result["truncated"]
    assert [hit["handle"]["document_id"] for hit in result["hits"]] == [
        heading["document_id"], body["document_id"], tied["document_id"],
    ]
    assert all("[" in hit["snippet"] and "body" not in hit for hit in result["hits"])
    assert fts.search(conn, "resume", project="wrong", document_id=heading["document_id"])["hits"] == []
    assert len(fts.search(conn, "resume", document_id=body["document_id"])["hits"]) == 1
    assert storage.reads == []


def test_current_search_index_deactivates_and_reactivates_republished_versions(conn, storage):
    old = publish(conn, storage, "# Old\nobsolete needle\n")
    new = publish(conn, storage, "# New\ncurrent needle\n")
    assert new["document_id"] == old["document_id"]
    assert fts.search(conn, "obsolete", project="project")["hits"] == []
    hits = fts.search(conn, "needle", project="project")["hits"]
    assert [hit["handle"]["version_id"] for hit in hits] == [new["version_id"]]
    assert conn.execute("SELECT active FROM doc_search_rows WHERE version_id = ?", (old["version_id"],)).fetchall() == [(0,), (0,)]
    with conn:
        conn.execute("INSERT INTO doc_fts(doc_fts, rank) VALUES ('integrity-check', 1)")
        fts.index_version(conn, new["version_id"])
    assert fts.search(conn, "needle", project="project")["hits"] == hits
    assert storage.manifest(conn, old["version_id"])[1]["heading"] == "Old"
    again = publish(conn, storage, "# Old\nobsolete needle\n")
    assert again == old | {"created": False, "republished": True}
    assert fts.search(conn, "current", project="project")["hits"] == []
    hits = fts.search(conn, "needle", project="project")["hits"]
    assert [hit["handle"]["version_id"] for hit in hits] == [old["version_id"]]
    with conn:
        conn.execute("INSERT INTO doc_fts(doc_fts, rank) VALUES ('integrity-check', 1)")


def test_search_serialized_budget_and_typed_errors(conn, storage):
    publish(conn, storage, '# 👩🏻\nneedle "escaped" résumé\n', title="🧪" * 80)
    publish(conn, storage, "# Other\nneedle\n", locator="other")
    all_hits = fts.search(conn, "needle", project="project")["hits"]
    one = {"hits": [{"handle": all_hits[0]["handle"]}], "truncated": True}
    exact = wire_size(one)
    assert fts.search(conn, "needle", project="project", budget=exact) == one
    assert fts.search(conn, "needle", project="project", limit=1)["truncated"]
    with pytest.raises(DocumentResponseError) as exhausted:
        fts.search(conn, "needle", project="project", budget=exact - 1)
    assert exhausted.value.code == "budget"
    with pytest.raises(DocumentResponseError) as invalid:
        fts.search(conn, '"unterminated', project="project")
    assert invalid.value.code == "invalid"
    with pytest.raises(DocumentResponseError, match="project scope"):
        fts.search(conn, "needle")


@pytest_asyncio.fixture
async def agent(storage, tmp_path):
    from khonliang_bus.testing import AgentTestHarness
    from store.agent import StoreAgent
    from store.local_store import LocalArtifactStore

    class TestLocal(LocalArtifactStore):
        def _connect(self):
            new = self._conn is None
            conn = super()._connect()
            if new and conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'fake_bodies'").fetchone() is None:
                # Create fixtures for the isolated search worktree; an integrated
                # Store's real manifest schema already has the same tables.
                storage.init(conn)
            return conn

    local = TestLocal(str(tmp_path / "artifacts.db"))
    harness = AgentTestHarness(StoreAgent)
    fallback = harness.agent.set_backend(local)
    try:
        yield harness, local
    finally:
        await harness.agent.shutdown()
        await fallback.close()


def request_for(text="# Heading\r\nneedle\r\n"):
    return {"kind": "paper", "title": "Paper", "content": text, "producer": "researcher",
            "idempotency_key": "source-retry", "document": {"project": "project", "owner": "researcher",
            "title": "Paper", "media_type": "text/markdown", "legacy_id": "source"}}


@pytest.mark.asyncio
async def test_publish_retry_and_search_skills(agent):
    harness, local = agent
    request = request_for()
    result = await harness.call("artifact_create", request)
    assert result["sha256"] == sha256(request["content"].encode()).hexdigest()
    reverse = dict(reversed(tuple(request["document"].items())))
    assert await harness.call("artifact_create", {**request, "document": reverse}) == result
    conflict = await harness.call("artifact_create", {**request, "document": {**reverse, "project": "wrong"}})
    assert conflict["error"]["code"] == "conflict"
    raw = await harness.call("artifact_get", {"id": result["id"]})
    assert raw["text"] == request["content"]
    hit = (await harness.call("artifact_grep", {"mode": "indexed", "query": "needle", "project": "project"}))["hits"][0]
    assert hit["handle"]["version_id"] == result["version_id"]
    assert local._connect().execute("SELECT raw_artifact_id FROM doc_versions").fetchone()[0] == result["id"]
    plain = {key: value for key, value in request.items() if key != "document"}
    plain["idempotency_key"] = "unchanged-raw-key"
    assert await harness.call("artifact_create", plain) == await harness.call("artifact_create", plain)
    original_fields = dict(id="", size_bytes=len(request["content"].encode()), sha256=result["sha256"],
                           kind="paper", title="Paper", producer="researcher", session_id="", trace_id="",
                           content_type="text/plain", metadata="{}", source_artifacts="[]",
                           extra="{}", ttl=None, created_at=None)
    original_hash = sha256(json.dumps(["create", original_fields], sort_keys=True).encode()).hexdigest()
    binding = local._connect().execute(
        "SELECT request_sha256 FROM artifact_idempotency WHERE key = ?",
        (json.dumps(["researcher", plain["idempotency_key"]], separators=(",", ":")),),
    ).fetchone()
    assert binding[0] == original_hash


@pytest.mark.asyncio
async def test_failing_fts_hook_rolls_back_raw_artifact_and_doc(agent, monkeypatch):
    import store.agent

    def reject(conn, version_id, previous_version_id):
        assert conn.in_transaction and conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 1
        raise ValueError("indexing failed")

    harness, local = agent
    with monkeypatch.context() as patch:
        patch.setattr(store.agent, "index_version", reject)
        failed = await harness.call("artifact_create", request_for())
    assert failed["error"]["code"] == "invalid"
    for table in ("artifacts", "artifact_idempotency", "documents", "doc_versions"):
        assert local._connect().execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
    assert (await harness.call("artifact_create", request_for()))["document_id"].startswith("doc_")
