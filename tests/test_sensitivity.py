import base64
import json
import sqlite3
from contextlib import closing

import httpx
import pytest

from store.artifacts import BusBackedArtifactStore
from store.composite import CompositeArtifactBackend
from store.review.ledger import Ledger
from store.viewer import server as viewer_server
from tests.test_blob_core import REGISTRATION, blob_agent, make_pdf
from tests.test_distill_skills import dispatcher, distill, fact
from tests.test_review import decide, proposal

pytestmark = pytest.mark.asyncio
SECRET = "Hazel Bent"
TITLE = "Private envelope"


async def register(harness, root):
    path = make_pdf(root / "secret.pdf")
    return await harness.call("blob_put", {
        **REGISTRATION, "path": str(path), "title": TITLE, "source": {"citation": SECRET}, "metadata": {"facet": SECRET},
    })


def assert_hidden(result):
    payload = json.dumps(result)
    assert SECRET not in payload and TITLE not in payload


@pytest.mark.parametrize("origin", ["agent", "operator", "mcp", "gateway", "unknown", None])
async def test_private_blob_artifact_and_extraction_reads(blob_agent, origin):
    harness, root, _ = blob_agent
    blob = await register(harness, root)
    blob_id = blob["blob_id"]
    public_sibling = await harness.call("blob_link", {
        **REGISTRATION, "blob_id": blob_id, "project": "library", "sensitivity": "public",
    })
    recipe = {"extractor": "local-ocr", "extractor_version": "1", "document_id": public_sibling["document_id"]}
    ocr = await harness.call("doc_publish_extraction", {
        **recipe, "model": "internal", "pages": [{"page_no": 1, "text": SECRET, "needs_review": True,
                                                  "review_reason": SECRET}],
    })
    art = await harness.call("artifact_create", {
        "kind": "photo_description", "title": TITLE, "content": f"# {TITLE}\n\n{SECRET}",
        "metadata": {"source_blob": blob_id, "sensitivity": "public", "facet": SECRET},
        "document": {"project": "library", "owner": "fixture-agent", "title": TITLE, "media_type": "text/markdown",
                     "source_locator": SECRET},
    })
    indexed = {"project": "library", "version_id": art["version_id"]}
    outline = await harness.call("artifact_excerpt", {**indexed, "mode": "outline"})
    section = next(section for section in outline["sections"] if section["heading"] == TITLE)
    body = section["body_hash"]
    anchor = {"version": 1, "exact": SECRET, "prefix": "", "suffix": ""}
    artifact_id = {"id": art["id"]}
    reads = [
        ("artifact_get", artifact_id, "text"), ("artifact_head", artifact_id, "text"),
        ("artifact_tail", artifact_id, "text"), ("artifact_grep", {**artifact_id, "pattern": "Hazel"}, "text"),
        ("artifact_excerpt", {**artifact_id, "start_line": 1, "end_line": 5}, "text"),
        ("artifact_excerpt", {**indexed, "mode": "section", "body_hash": body}, "body"),
        ("artifact_excerpt", {**indexed, "mode": "cite", "body_hash": body, "anchor": anchor}, "exact"),
    ]
    trusted = origin in ("agent", "operator")
    for skill, args, field in reads:
        result = await harness.call(skill, args, origin=origin)
        if trusted:
            assert SECRET in result[field], (skill, args)
        else:
            assert result[field] is None and result["redacted"] == "private"
            assert_hidden(result)
    result = await harness.call("artifact_excerpt", {**indexed, "mode": "outline"}, origin=origin)
    addressed = next(entry for entry in result["sections"] if entry["ordinal"] == section["ordinal"])
    assert addressed["heading"] == (TITLE if trusted else None)
    raw_meta = await harness.call("artifact_metadata", artifact_id, origin=origin)
    assert raw_meta["title"] == (TITLE if trusted else None)
    listed = await harness.call("artifact_list", {"kind": "photo_description"}, origin=origin)
    assert listed["artifacts"][0]["title"] == (TITLE if trusted else None)
    extracted = await harness.call("doc_extraction_get", recipe, origin=origin)
    assert extracted["version_id"] == ocr["version_id"]
    assert extracted["pages"][0]["text"] == (SECRET if trusted else None)
    looked_up = await harness.call("blob_metadata", {"blob_id": blob_id}, origin=origin)
    assert looked_up["sensitivity"] == "private"
    assert looked_up["registrations"][0]["source"] == ({"citation": SECRET} if trusted else None)
    assert looked_up["registrations"][0]["title"] == (TITLE if trusted else None)

    hits = (await harness.call("blob_search", origin=origin))["hits"]
    assert hits
    if not trusted:
        assert all(hit["redacted"] == "private" and hit["title"] is None for hit in hits)
        assert_hidden(hits)
    for skill, args, collection in [
        ("blob_search", {"query": "Hazel", "fuzzy": True, "project": "library"}, "hits"),
        ("blob_search", {"metadata": {"facet": SECRET}}, "hits"),
        ("artifact_grep", {"mode": "indexed", "query": "Hazel", "fuzzy": True, "project": "library"}, "hits"),
        ("artifact_list", {"metadata": {"facet": SECRET}}, "artifacts"),
    ]:
        result = await harness.call(skill, args, origin=origin)
        if trusted:
            assert result[collection]
        else:
            assert result[collection] == []
    location = await harness.call("blob_locate", {"document_id": public_sibling["document_id"]}, origin=origin)
    thumb = await harness.call("blob_thumbnail", {"blob_id": blob_id}, origin=origin)
    if trusted:
        assert location["path"] and thumb["content_b64"]
    else:
        assert location["document_id"] == public_sibling["document_id"] and location["blob_id"] == blob_id
        assert location["path"] is None and thumb["content_b64"] is None
        assert location["error"]["code"] == thumb["error"]["code"] == "forbidden"
        assert location["redacted"] == thumb["redacted"] == "private"


async def test_sensitivity_changes_are_attributed_append_only_and_live(blob_agent):
    harness, root, db = blob_agent
    blob = await register(harness, root)
    blob_id = blob["blob_id"]
    sibling = await harness.call("blob_link", {
        **REGISTRATION, "blob_id": blob_id, "project": "library",
    })
    art = await harness.call("artifact_create", {
        "kind": "photo_description", "title": TITLE, "content": SECRET,
        "metadata": {"source_blob": blob_id, "sensitivity": "private"},
    })
    args = {"blob_id": blob_id, "sensitivity": "public", "reason": "approved release", "project": "archive"}
    for origin in ("mcp", "unknown", None):
        denied = await harness.call("blob_set_sensitivity", {**args, "origin": "agent"}, origin=origin)
        assert denied["error"]["code"] == "forbidden"
    forged = await harness.agent._dispatch_request({
        "operation": "blob_set_sensitivity", "args": args, "origin": "operator", "principal": "ops",
    })
    assert forged["error"]["code"] == "forbidden"
    result = await harness.call("blob_set_sensitivity", args, origin="operator", principal="ops")
    assert result["registrations"] == 1 and result["sensitivity"] == "private"
    location = await harness.call("blob_locate", {"document_id": blob["document_id"]}, origin="mcp")
    assert location["error"]["code"] == "forbidden"
    assert (await harness.call("blob_set_sensitivity", {**args, "project": "missing"}))["error"]["code"] == "not_found"
    assert (await harness.call("blob_set_sensitivity", {**args, "project": "library"}))["sensitivity"] == "public"
    location = await harness.call("blob_locate", {"blob_id": blob_id}, origin=None)
    assert location["path"] and location["sensitivity"] == "public"
    assert (await harness.call("blob_metadata", {"blob_id": blob_id}, origin="mcp"))["registrations"][0]["title"] == TITLE
    assert (await harness.call("blob_thumbnail", {"blob_id": blob_id}, origin=None))["content_b64"]
    assert (await harness.call("artifact_get", {"id": art["id"]}, origin=None))["text"] == SECRET
    args.update(project=None, sensitivity="private", reason="withdrew approval")
    assert (await harness.call("blob_set_sensitivity", args))["registrations"] == 2
    assert (await harness.call("artifact_get", {"id": art["id"]}, origin="mcp"))["text"] is None
    assert (await harness.call("blob_unlink", {"document_id": sibling["document_id"]}, origin="mcp"))["error"]["code"] == "forbidden"
    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute("""SELECT document_id, project, principal, origin, old_sensitivity, new_sensitivity, reason
                               FROM blob_sensitivity_ledger ORDER BY id""").fetchall()
        assert rows[:2] == [
            (blob["document_id"], "archive", "ops", "operator", "private", "public", "approved release"),
            (sibling["document_id"], "library", "fixture-agent", "agent", "private", "public", "approved release"),
        ]
        assert set(rows[2:]) == {
            (blob["document_id"], "archive", "fixture-agent", "agent", "public", "private", "withdrew approval"),
            (sibling["document_id"], "library", "fixture-agent", "agent", "public", "private", "withdrew approval"),
        }
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM blob_sensitivity_ledger")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("UPDATE blob_sensitivity_ledger SET reason = 'unknown'")
    for doc in (blob["document_id"], sibling["document_id"]):
        assert "error" not in await harness.call("blob_unlink", {"document_id": doc})
    derived = await harness.call("artifact_create", {
        "kind": "photo_description", "title": TITLE, "content": SECRET,
        "metadata": {"source_blob": blob_id},
    })
    reclaimed = await harness.call("blob_gc", {"dry_run": False, "grace_seconds": 0})
    assert [row["blob_id"] for row in reclaimed["deleted"]] == [blob_id]
    assert (await harness.call("artifact_get", {"id": derived["id"]}, origin=None))["text"] is None


async def test_display_rechecks_private_policy_for_non_loopback_peers(blob_agent, monkeypatch):
    harness, root, _ = blob_agent
    blob_id = (await register(harness, root))["blob_id"]
    art = await harness.call("artifact_create", {
        "kind": "photo_description", "title": TITLE, "content": SECRET,
        "metadata": {"source_blob": blob_id},
    })
    toggle = {"blob_id": blob_id, "sensitivity": "public", "reason": "release"}
    await harness.call("blob_set_sensitivity", toggle)
    view = await harness.call("display", {"artifacts": [{"id": art["id"]}]}, origin=None)
    http_server = viewer_server.ensure_server()._server
    get_request = http_server.get_request

    def remote_peer():
        sock, (_, port) = get_request()
        return sock, ("192.0.2.10", port)

    async with httpx.AsyncClient() as browser:
        with monkeypatch.context() as patch:
            patch.setattr(http_server, "get_request", remote_peer)
            assert SECRET in (await browser.get(view["url"])).text
            await harness.call("blob_set_sensitivity", {**toggle, "sensitivity": "private"})
            denied = await browser.get(view["url"])
            assert denied.status_code == 403 and SECRET not in denied.text
        assert SECRET in (await browser.get(view["url"])).text


async def test_composite_bus_only_private_metadata_blocks_remote_view_and_grep(blob_agent, monkeypatch):
    harness, _, _ = blob_agent
    original = harness.agent._backend
    private = {"id": "art_bus_private", "kind": "note", "title": TITLE,
               "metadata": {"sensitivity": "private", "facet": SECRET}}
    public = {"id": "art_bus_public", "kind": "note", "title": "Public", "metadata": {"facet": SECRET}}
    grep_calls = []

    def bus(request):
        path = request.url.path
        if path.endswith("/content"):
            return httpx.Response(200, json={"artifact": private, "text": SECRET, "truncated": False})
        if path.endswith("/grep"):
            grep_calls.append(request)
            return httpx.Response(200, json={"error": "grep timed out"})
        if path.endswith("/art_bus_private"):
            return httpx.Response(200, json=private)
        if path == "/v1/artifacts":
            return httpx.Response(200, json=[private, public])
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(bus)) as client:
        harness.agent.set_backend(
            CompositeArtifactBackend(original.local, BusBackedArtifactStore("http://bus.invalid", client=client)),
        )
        try:
            args = {"id": private["id"], "pattern": "Hazel"}
            result = await harness.call("artifact_grep", args, origin="mcp")
            assert result["redacted"] == "private" and result["text"] is None
            assert not grep_calls
            assert "error" in await harness.call("artifact_grep", args)
            assert len(grep_calls) == 1
            filtered = await harness.call("artifact_list", {"limit": 1, "metadata": {"facet": SECRET}}, origin=None)
            assert [item["id"] for item in filtered["artifacts"]] == [public["id"]]

            view = await harness.call("display", {"artifacts": [{"id": private["id"]}]}, origin=None)
            http_server = viewer_server.ensure_server()._server
            get_request = http_server.get_request

            def remote_peer():
                sock, (_, port) = get_request()
                return sock, ("192.0.2.10", port)

            async with httpx.AsyncClient() as browser:
                with monkeypatch.context() as patch:
                    patch.setattr(http_server, "get_request", remote_peer)
                    denied = await browser.get(view["url"])
                    assert denied.status_code == 403 and SECRET not in denied.text
                assert SECRET in (await browser.get(view["url"])).text
        finally:
            harness.agent.set_backend(original)


async def test_filtered_search_limits_apply_to_public_matches(blob_agent):
    harness, root, _ = blob_agent
    public_blob = await harness.call("blob_put", {
        **REGISTRATION, "path": str(make_pdf(root / "public.pdf", pages=2)),
        "sensitivity": "public", "metadata": {"facet": SECRET},
    })
    private_blob = await register(harness, root)
    for blob in (public_blob, private_blob):
        await harness.call("doc_publish_extraction", {
            "document_id": blob["document_id"], "extractor": "ocr", "extractor_version": "1", "model": "local",
            "pages": [{"page_no": 1, "text": SECRET, "needs_review": False}],
        })
    for filters in ({"query": "Hazel"}, {"query": "Hazel", "fuzzy": True}, {"metadata": {"facet": SECRET}}):
        result = await harness.call("blob_search", {**filters, "limit": 1}, origin="mcp")
        assert [hit["blob_id"] for hit in result["hits"]] == [public_blob["blob_id"]]
        assert not result["truncated"] and "next_cursor" not in result

    public, private = [
        await harness.call("artifact_create", {
            "kind": "note", "title": title, "content": f"# {title}\n\n{SECRET}",
            "metadata": {"source_blob": blob["blob_id"], "facet": SECRET},
            "document": {"project": "notes", "owner": "fixture-agent", "title": title, "media_type": "text/markdown",
                         "source_locator": title},
        }) for blob, title in ((public_blob, "Public note"), (private_blob, TITLE))
    ]
    raw = await harness.call("artifact_grep", {"id": private["id"], "pattern": "("}, origin=None)
    assert raw["redacted"] == "private" and raw["text"] is None
    for fuzzy in [False, True]:
        indexed = await harness.call("artifact_grep", {
            "mode": "indexed", "project": "notes", "query": "Hazel", "limit": 1, "fuzzy": fuzzy,
        }, origin=None)
        assert [hit["handle"]["document_id"] for hit in indexed["hits"]] == [public["document_id"]]
        assert not indexed["truncated"]
    filtered = await harness.call("artifact_list", {"metadata": {"facet": SECRET}, "limit": 1}, origin=None)
    assert [item["id"] for item in filtered["artifacts"]] == [public["id"]]


async def test_private_distill_results_follow_source_policy(distill, monkeypatch):
    harness, local, root = distill
    path = make_pdf(root / "distill.pdf")
    blob = await harness.call("blob_put", {
        **REGISTRATION, "content_b64": base64.b64encode(path.read_bytes()).decode("ascii"),
    })
    doc = blob["document_id"]
    ocr = await harness.call("doc_publish_extraction", {
        "document_id": doc, "extractor": "ocr", "extractor_version": "1", "model": "local",
        "pages": [{"page_no": 1, "text": f"Warranty deed to {SECRET}. Paid $400 in 1855.", "needs_review": False}],
    })
    selector = {"document_id": doc, "version_id": ocr["version_id"], "profile": "deed"}
    dispatcher(monkeypatch, local, lambda _: {"grantees": [{"name": fact(SECRET)}],
                                             "consideration": fact("$400"), "signing_date": fact("1855")})
    visible = await harness.call("artifact_distill", selector)
    assert visible["record"]["grantees"][0]["name"]["value"] == SECRET
    aid = visible["artifact_id"]
    job = await local.distill_job_create(harness.agent._distill_config, selector)
    item = await local.distill_job_next()
    await local.distill_job_finish(item, visible)
    for origin in ("agent", "mcp", None):
        result = await harness.call("artifact_distill", selector, origin=origin)
        status = await harness.call("distill_status", job, origin=origin)
        assert result["artifact_id"] == status["items"][0]["artifact_id"] == aid
        if origin == "agent":
            assert SECRET in result["digest"]
            assert "redacted" not in status["items"][0]
        else:
            assert result["record"] is None and result["digest"] is None
            assert result["redacted"] == status["items"][0]["redacted"] == "private"
            assert_hidden([result, status])
        for filters in (
            {"query": "Hazel"}, {"field": "grantees.name"}, {"value": "Hazel"},
            {"field": "consideration", "min": 300, "max": 500},
            {"field": "signing_date", "from": "1854", "to": "1856"},
        ):
            hits = (await harness.call("distill_search", filters, origin=origin))["hits"]
            if origin == "agent":
                assert [hit["artifact_id"] for hit in hits] == [aid]
            else:
                assert hits == []
        if origin != "agent":
            inventory = await harness.call("distill_search", {}, origin=origin)
            assert inventory["hits"] and all(hit["redacted"] == "private" and hit["value"] is None
                                             for hit in inventory["hits"])
            batch = await harness.call("distill_many", {"profile": "deed", "query": "Hazel", "project": "archive"},
                                       origin=origin)
            assert batch["error"]["code"] == "not_found"
    assert (await harness.call("artifact_get", {"id": aid}, origin=None))["text"] is None
    await harness.call("blob_set_sensitivity", {"blob_id": blob["blob_id"], "sensitivity": "public", "reason": "release"})
    assert (await harness.call("distill_search", {"query": "Hazel"}, origin=None))["hits"][0]["value"] == SECRET


async def test_review_queue_and_verdicts_redact_inherited_and_default_private_items(blob_agent):
    harness, root, _ = blob_agent
    blob_id = (await register(harness, root))["blob_id"]
    related = await harness.call("artifact_create", {
        "kind": "photo_description", "title": TITLE, "content": SECRET, "metadata": {"source_blob": blob_id},
    })
    items = [
        proposal("default"),
        {**proposal("blob"), "sensitivity": "public", "sources": [blob_id]},
        {**proposal("artifact"), "sensitivity": "public", "sources": [related["id"]]},
        {**proposal("public"), "sensitivity": "public"},
    ]
    assert (await harness.call("review_publish", {"items": [{**items[0], "sensitivity": "internal"}]}))["error"]["code"] == "invalid"
    assert all(item["version"] == 1 for item in (await harness.call("review_publish", {"items": items}))["items"])
    local = harness.agent._local_authority()
    ledger = Ledger(lambda: harness.agent._blob_connection(local))
    for item in items:
        item_id = item["item_id"]
        decide(ledger, item_id=item_id, verdict_id=f"verdict-{item_id}", action="edit",
               edited_fields={"name": SECRET}, note=TITLE)
    for origin in ("agent", "mcp", None):
        queue = await harness.call("review_list", {"include_text": True}, origin=origin)
        history = await harness.call("review_history", {}, origin=origin)
        assert len(queue["items"]) == len(history["verdicts"]) == 4
        for item in queue["items"]:
            hidden = origin != "agent" and item["item_id"] != "public"
            assert item["title"] == (None if hidden else "Check the name")
            assert item["summary"] == (None if hidden else "Read the inscription")
            assert item["fields"] == (None if hidden else {"name": "A. Stone", "year": 1893})
            assert item.get("redacted") == ("private" if hidden else None)
        for verdict in history["verdicts"]:
            hidden = origin != "agent" and verdict["item_id"] != "public"
            assert verdict["edited_fields"] == (None if hidden else {"name": SECRET})
            assert verdict["previous"]["fields"] == (None if hidden else {"name": "A. Stone", "year": 1893})
            assert verdict["note"] == (None if hidden else TITLE)
    stale = await harness.call("review_publish", {"items": [{**items[0], "expected_version": 1}]}, origin="mcp")
    assert stale["current"]["fields"] is None and stale["error"]["code"] == "stale"
    changed = await harness.call("review_publish", {"items": [{**items[0], "sensitivity": "public"}]})
    assert changed["items"][0]["version"] == 3
    past = await harness.call("review_history", {"item_id": "default"}, origin="mcp")
    assert past["verdicts"][0]["edited_fields"] is None
    harness.agent._reviewer = "Fixture Reviewer"
    review = await harness.call("review_open", {}, origin="mcp")
    async with httpx.AsyncClient() as browser:
        page = await browser.get(f"{review['url']}/history?item_id=default")
        assert page.status_code == 200 and TITLE in page.text
