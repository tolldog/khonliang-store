import json

import pytest

from store.docs.retrieve import DocumentResponseError, retrieve, wire_size
from tests.test_doc_search import agent, conn, docindex, publish, request_for, storage


def test_outline_budget_does_not_read_bodies_and_cursor_pins_version(conn, storage):
    v1 = publish(conn, storage, "intro\n# One\nold\n# Two\nsecond\n")
    args = dict(mode="outline", project="project", document_id=v1["document_id"])
    storage.reads.clear()
    full = retrieve(conn, **args, budget=4000)
    first_cursor = f"outline:{v1['version_id']}:0:1"
    first = {**full, "sections": full["sections"][:1], "cursor": first_cursor}
    assert retrieve(conn, **args, budget=wire_size(first)) == first
    with pytest.raises(DocumentResponseError) as too_small:
        retrieve(conn, **args, budget=wire_size(first) - 1)
    assert too_small.value.code == "budget"
    assert full["tree_hash"] == v1["tree_hash"]
    assert [row["heading"] for row in full["sections"]][1:] == ["One", "Two"]
    assert all("body" not in row and len(row["subtree_hash"]) == 64 for row in full["sections"])
    assert storage.reads == []

    v2 = publish(conn, storage, "# New\nnew head\n")
    storage.reads.clear()
    next_page = retrieve(conn, **args, cursor=first_cursor, budget=4000)
    assert next_page["sections"] == full["sections"][1:]
    assert next_page["version_id"] == v1["version_id"] and next_page["cursor"] is None
    with pytest.raises(DocumentResponseError) as invalid:
        retrieve(conn, **args, version_id=v2["version_id"], cursor=first_cursor, budget=4000)
    assert invalid.value.code == "invalid"
    assert storage.reads == []


def test_section_paging_at_utf8_boundaries_reads_only_selected_body(conn, storage):
    body = ('\U0001f9eaβ"\\\t\n\n' * 35)
    doc = publish(conn, storage, f"# First\nother\n# Target\n{body}# Other\nnot requested\n")
    version = doc["version_id"]
    target = storage.manifest(conn, version)[2]
    args = dict(mode="section", project="project", version_id=version, path=target["heading_path"])
    storage.reads.clear()
    first = retrieve(conn, **args, budget=390)
    assert first["handle"]["ordinal"] == target["ordinal"]
    assert first["cursor"] and len(first["body"]) < len(body)
    assert wire_size(first) <= 390
    assert first["end_byte"] == len(first["body"].encode())
    chunks = [first["body"]]
    end = first["end_byte"]
    while first["cursor"]:
        first = retrieve(conn, mode="section", project="project", cursor=first["cursor"], budget=390)
        assert first["start_byte"] == end and wire_size(first) <= 390
        assert first["end_byte"] - end == len(first["body"].encode())
        end = first["end_byte"]
        chunks.append(first["body"])
    assert "".join(chunks) == body and end == len(body.encode())
    assert storage.reads == [target["body_hash"]] * len(chunks)
    with pytest.raises(DocumentResponseError) as invalid:
        retrieve(conn, **args, cursor=f"section:{version}:{target['ordinal']}:1", budget=4000)
    assert invalid.value.code == "invalid"


def test_ambiguous_hash_and_foreign_project_fail_before_body_read(conn, storage):
    doc = publish(conn, storage, "# Same\nshared\n# Same\nshared\n")
    version = doc["version_id"]
    _, first, second = storage.manifest(conn, version)
    assert first["body_hash"] == second["body_hash"]
    storage.reads.clear()
    args = dict(mode="section", version_id=version, body_hash=first["body_hash"], budget=4000)
    with pytest.raises(DocumentResponseError) as ambiguous:
        retrieve(conn, **args, project="project")
    assert ambiguous.value.code == "ambiguous"
    with pytest.raises(DocumentResponseError) as missing:
        retrieve(conn, **args, project="foreign", path=second["heading_path"])
    assert missing.value.code == "not_found"
    assert storage.reads == []
    section = retrieve(conn, **args, project=None, path=second["heading_path"])
    assert section["handle"]["ordinal"] == second["ordinal"]
    assert section["body"] == "shared\n"


def test_pinned_cite_verifies_exact_quote_and_trims_optional_context(conn, storage):
    exact = 'café "🧪"'
    old = publish(conn, storage, f"# Target\nα pre {exact} post\n# Distinct\n{exact}\n")
    row = storage.manifest(conn, old["version_id"])[1]
    publish(conn, storage, "# Target\nreplacement\n")
    storage.reads.clear()
    args = dict(mode="cite", project="project", version_id=old["version_id"], body_hash=row["body_hash"],
                anchor=docindex.QuoteAnchor(exact, "pre ", " post", (99, 99 + len(exact.encode()))).to_wire())
    full = retrieve(conn, **args, budget=4000)
    pinned_locator, = conn.execute(
        "SELECT source_locator FROM doc_versions WHERE version_id = ?", (old["version_id"],),
    ).fetchone()
    assert full["source_locator"] == pinned_locator
    assert full["start_byte"] == len("α pre ".encode())
    assert full["end_byte"] - full["start_byte"] == len(exact.encode())
    assert full["exact"] == exact and full["handle"]["version_id"] == old["version_id"]
    assert full["context_before"] == "α pre " and full["context_after"] == " post\n"
    minimal = {key: full[key] for key in ("handle", "exact", "start_byte", "end_byte")}
    assert retrieve(conn, **args, budget=wire_size(minimal)) == minimal
    with pytest.raises(DocumentResponseError) as exhausted:
        retrieve(conn, **args, budget=wire_size(minimal) - 1)
    assert exhausted.value.code == "budget"
    assert storage.reads == [row["body_hash"]] * 3


def test_stale_and_ambiguous_anchors_never_substitute_evidence(conn, storage):
    doc = publish(conn, storage, "# Target\nsame same\n# Other\nunique\n")
    row = storage.manifest(conn, doc["version_id"])[1]
    args = dict(mode="cite", project="project", version_id=doc["version_id"],
                path=row["heading_path"], budget=4000)
    for exact, code in (("same", "ambiguous"), ("unique", "stale_anchor")):
        with pytest.raises(DocumentResponseError) as rejected:
            retrieve(conn, **args, anchor=docindex.QuoteAnchor(exact).to_wire())
        assert rejected.value.code == code
    hint = docindex.QuoteAnchor("same", offset_hint=(5, 9)).to_wire()
    assert retrieve(conn, **args, anchor=hint)["start_byte"] == 5
    with pytest.raises(DocumentResponseError) as rejected:
        retrieve(conn, **args, body_hash="0" * 64, anchor=hint)
    assert rejected.value.code == "stale_anchor"


@pytest.mark.asyncio
async def test_excerpt_skill_bounded_errors_and_verified_pack_reads(agent):
    harness, local = agent
    created = await harness.call("artifact_create", request_for())
    document = {"version_id": created["version_id"]}
    args = {"mode": "outline", **document}
    outline = await harness.call("artifact_excerpt", args)
    assert outline["version_id"] == document["version_id"]
    section = outline["sections"][1]
    cite = {"mode": "cite", **document, "path": section["heading_path"],
            "anchor": docindex.QuoteAnchor("needle").to_wire()}
    assert (await harness.call("artifact_excerpt", cite))["exact"] == "needle"
    minimal = {"error": {"code": "budget"}}
    assert await harness.call("artifact_excerpt", {**cite, "budget_chars": wire_size(minimal)}) == minimal
    assert await harness.call("artifact_excerpt", {**cite, "budget_chars": 1}) == minimal
    conn = local._connect()
    with conn:
        conn.execute("UPDATE fake_bodies SET body = ? WHERE body_hash = ?", (b"forged", section["body_hash"]))
    failed = await harness.call("artifact_excerpt", cite)
    assert failed["error"]["code"] == "integrity" and "forged" not in json.dumps(failed)


@pytest.mark.asyncio
async def test_unavailable_tier_keeps_the_authorized_section_handle(agent, storage, monkeypatch):
    harness, _ = agent
    created = await harness.call("artifact_create", request_for())
    doc = {"version_id": created["version_id"]}
    outline = await harness.call("artifact_excerpt", {"mode": "outline", **doc})
    section = outline["sections"][1]
    args = {"mode": "section", **doc, "path": section["heading_path"]}

    def offline(conn, body_hash):
        assert body_hash == section["body_hash"]
        raise storage.DocumentError("tier_unavailable", "local pack is unavailable")

    monkeypatch.setattr(storage, "read_body", offline)
    error = await harness.call("artifact_excerpt", args)
    assert error["error"]["code"] == "tier_unavailable"
    assert error["handle"] == {key: section[key] for key in (
        "document_id", "version_id", "ordinal", "heading_path", "body_hash",
    )}
    minimal = {"error": {"code": "tier_unavailable"}}
    assert await harness.call("artifact_excerpt", {**args, "budget_chars": wire_size(minimal)}) == minimal
