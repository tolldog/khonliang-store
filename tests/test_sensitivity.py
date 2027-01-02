import asyncio
import base64
import json
import sqlite3
from contextlib import closing
from pathlib import Path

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

    listing = await harness.call("blob_search", origin=origin)
    if trusted:
        assert {hit["document_id"] for hit in listing["hits"]} == {blob["document_id"], public_sibling["document_id"]}
    else:
        assert listing == {"hits": [], "truncated": False}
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
    assert location["path"] is None and location["url"] is None
    assert not (db.parent / "blob_cache").exists()
    assert (await harness.call("blob_set_sensitivity", {**args, "project": "missing"}))["error"]["code"] == "not_found"
    assert (await harness.call("blob_set_sensitivity", {**args, "project": "library"}))["sensitivity"] == "public"
    location = await harness.call("blob_locate", {"blob_id": blob_id}, origin=None)
    assert location["sensitivity"] == "public"
    original_bytes = (root / "secret.pdf").read_bytes()
    assert Path(location["path"]).read_bytes() == original_bytes
    async with httpx.AsyncClient() as browser:
        downloaded = await browser.get(location["url"])
        assert downloaded.status_code == 200 and downloaded.content == original_bytes
    assert (await harness.call("blob_metadata", {"blob_id": blob_id}, origin="mcp"))["registrations"][0]["title"] == TITLE
    assert (await harness.call("blob_thumbnail", {"blob_id": blob_id}, origin=None))["content_b64"]
    assert (await harness.call("artifact_get", {"id": art["id"]}, origin=None))["text"] == SECRET
    args.update(project=None, sensitivity="private", reason="withdrew approval")
    assert (await harness.call("blob_set_sensitivity", args))["registrations"] == 2
    denied = await harness.call("blob_locate", {"blob_id": blob_id}, origin=None)
    assert denied["error"]["code"] == "forbidden" and denied["path"] is None and denied["url"] is None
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
    view = await harness.call("display", {"artifacts": [{"id": art["id"]}]})
    http_server = viewer_server.ensure_server()._server
    get_request = http_server.get_request

    def remote_peer():
        sock, (_, port) = get_request()
        return sock, ("192.0.2.10", port)

    async with httpx.AsyncClient() as browser:
        url = view["url"].partition("?")[0]
        assert (await browser.get(view["url"])).status_code == 200
        with monkeypatch.context() as patch:
            patch.setattr(http_server, "get_request", remote_peer)
            assert SECRET in (await browser.get(url)).text
            await harness.call("blob_set_sensitivity", {**toggle, "sensitivity": "private"})
            denied = await browser.get(url)
            assert denied.status_code == 403 and SECRET not in denied.text
        assert SECRET in (await browser.get(url)).text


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

            view = await harness.call("display", {"artifacts": [{"id": private["id"]}]})
            http_server = viewer_server.ensure_server()._server
            get_request = http_server.get_request

            def remote_peer():
                sock, (_, port) = get_request()
                return sock, ("192.0.2.10", port)

            async with httpx.AsyncClient() as browser:
                url = view["url"].partition("?")[0]
                assert (await browser.get(view["url"])).status_code == 200
                with monkeypatch.context() as patch:
                    patch.setattr(http_server, "get_request", remote_peer)
                    denied = await browser.get(url)
                    assert denied.status_code == 403 and SECRET not in denied.text
                assert SECRET in (await browser.get(url)).text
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
    for filters in ({}, {"query": "Hazel"}, {"query": "Hazel", "fuzzy": True}, {"metadata": {"facet": SECRET}}):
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
        assert status["items"][0]["artifact_id"] == aid
        if origin == "agent":
            assert result["artifact_id"] == aid and SECRET in result["digest"]
            assert "redacted" not in status["items"][0]
        else:
            assert result["error"]["code"] == "not_found"
            assert status["items"][0]["redacted"] == "private"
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
    denied = await harness.call("review_publish", {"items": [{**items[0], "expected_version": 1}]}, origin="mcp")
    assert denied["error"]["code"] == "forbidden" and "current" not in denied
    changed = await harness.call("review_publish", {"items": [{**items[0], "sensitivity": "public"}]})
    assert changed["items"][0]["version"] == 3
    past = await harness.call("review_history", {"item_id": "default"}, origin="mcp")
    assert past["verdicts"][0]["edited_fields"] is None
    harness.agent._reviewer = "Fixture Reviewer"
    denied = await harness.call("review_open", {}, origin="mcp")
    assert denied["error"]["code"] == "forbidden" and "url" not in denied
    assert harness.agent._review_server is None
    review = await harness.call("review_open", {}, origin="operator")
    base = review["url"].partition("?")[0]
    async with httpx.AsyncClient() as browser:
        history = f"{base}/history?item_id=default"
        assert (await browser.get(base)).status_code == 403
        assert (await browser.get(history)).status_code == 403
        assert (await browser.post(f"{base}/item/default")).status_code == 403
        entry = await browser.get(review["url"])
        assert entry.status_code == 200 and '<meta http-equiv="refresh" content="0;url=/review">' in entry.text
        page = await browser.get(history)
        assert page.status_code == 200 and TITLE in page.text


async def test_untrusted_blob_ingest_cannot_set_or_change_sensitivity(blob_agent):
    harness, root, _ = blob_agent
    path = make_pdf(root / "untrusted.pdf")
    put = {**REGISTRATION, "content_b64": base64.b64encode(path.read_bytes()).decode(), "sensitivity": "public"}
    denied = await harness.call("blob_put", {**REGISTRATION, "path": str(path), "sensitivity": "public"}, origin="mcp")
    assert denied["error"]["code"] == "forbidden"
    first = await harness.call("blob_put", put, origin="mcp")
    ref = {"blob_id": first["blob_id"]}

    async def sensitivity():
        return (await harness.call("blob_metadata", ref))["sensitivity"]

    assert await sensitivity() == "private"
    link = {**REGISTRATION, **ref, "project": "linked"}
    denied = await harness.call("blob_link", {**link, "sensitivity": "public"}, origin="gateway")
    assert denied["error"]["code"] == "not_found"
    await harness.call("blob_put", {**put, "project": "second"})
    assert await sensitivity() == "private"
    await harness.call("blob_set_sensitivity", {**ref, "sensitivity": "public", "reason": "Reviewed"})
    assert (await harness.call("blob_put", {**put, "project": "untrusted", "sensitivity": "private"},
                               origin="mcp"))["registration_created"]
    assert (await harness.call("blob_link", {**link, "sensitivity": "private"}, origin="mcp"))["registration_created"]
    assert await sensitivity() == "public"
    assert (await harness.call("blob_put", {**put, "project": "third", "sensitivity": "private"}))["registration_created"]
    assert await sensitivity() == "private"


@pytest.mark.parametrize("skill", ["blob_put", "blob_link"])
async def test_trusted_private_registration_hides_metadata_of_previously_public_blob(blob_agent, skill):
    harness, root, _ = blob_agent
    put = {**REGISTRATION, "path": str(make_pdf(root / "public-first.pdf")), "sensitivity": "public"}
    original = await harness.call("blob_put", put)
    ref = {"blob_id": original["blob_id"]}
    private = await harness.call(skill, {
        **(put if skill == "blob_put" else REGISTRATION | ref),
        "project": "restricted", "title": TITLE, "metadata": {"note": SECRET}, "sensitivity": "private",
    })
    assert private["registration_created"]
    meta = await harness.call("blob_metadata", ref, origin="mcp")
    assert meta["sensitivity"] == "private"
    registration = next(row for row in meta["registrations"] if row["document_id"] == private["document_id"])
    assert registration["title"] is None and registration["metadata"] is None
    assert_hidden(meta)


async def test_untrusted_display_does_not_fetch_or_register_artifacts(blob_agent, monkeypatch):
    harness, _, _ = blob_agent
    artifact = await harness.call("artifact_create", {
        "kind": "note", "title": TITLE, "content": SECRET, "metadata": {"sensitivity": "private"},
    })

    async def forbidden_fetch(*args, **kwargs):
        pytest.fail("untrusted display fetched private artifact content")

    monkeypatch.setattr(harness.agent._backend, "get", forbidden_fetch)
    denied = await harness.call("display", {"artifacts": [artifact["id"]], "origin": "operator"}, origin="gateway")
    assert denied["error"]["code"] == "forbidden" and "url" not in denied


@pytest.mark.parametrize(("skill", "args"), [
    ("blob_gc", {"dry_run": False, "grace_seconds": 0}),
    ("blob_unlink", {"document_id": "doc_example"}),
    ("doc_publish_extraction", {"document_id": "doc_example", "pages": [{"page_no": 1, "text": "forged"}]}),
    ("review_publish", {"items": [proposal("forged")]}),
    ("artifact_reserve", {"kind": "note", "producer": "victim", "session_id": "session"}),
    ("artifact_commit", {"id": "art_example", "content": "forged"}),
    ("artifact_hold", {"id": "art_example", "holder": "victim", "reason": "forged"}),
    ("artifact_release", {"id": "art_example", "holder": "victim"}),
    ("artifact_holds", {"id": "art_example"}),
    ("artifact_create", {"kind": "note", "title": TITLE, "content": SECRET, "idempotency_key": "victim"}),
    ("store_maintenance", {"action": "sweep", "dry_run": False}),
    ("artifact_migrate_from_bus", {"limit": 1}),
])
async def test_untrusted_cannot_use_store_authority_skills(blob_agent, skill, args):
    harness, _, _ = blob_agent
    result = await harness.call(skill, args, origin="mcp")
    assert result["error"]["code"] == "forbidden"


async def test_private_sources_cannot_be_queued_by_direct_selectors(distill, monkeypatch):
    harness, _, root = distill
    blob = await harness.call("blob_put", {
        **REGISTRATION, "content_b64": base64.b64encode(make_pdf(root / "queue.pdf").read_bytes()).decode(),
    })
    await harness.call("doc_publish_extraction", {
        "document_id": blob["document_id"], "extractor": "ocr", "extractor_version": "1", "model": "local",
        "pages": [{"page_no": 1, "text": SECRET, "needs_review": False}],
    })
    artifact = await harness.call("artifact_create", {
        "kind": "note", "title": TITLE, "content": SECRET, "metadata": {"source_blob": blob["blob_id"]},
    })

    def should_not_queue(*args):
        pytest.fail("untrusted request queued private distill work")

    monkeypatch.setattr(harness.agent, "_kick_distill_worker", should_not_queue)
    for selector in ({"ids": [artifact["id"]]}, {"document_id": blob["document_id"]}, {"blob_id": blob["blob_id"]}):
        result = await harness.call("distill_many", {"profile": "deed", **selector}, origin="mcp")
        assert result["error"]["code"] == "not_found"
    for skill, args in (("artifact_distill", {"id": artifact["id"]}), ("artifact_distill_many", {"ids": [artifact["id"]]})):
        result = await harness.call(skill, args, origin="mcp")
        assert result["error"]["code"] == "not_found"


async def test_public_job_rechecks_privacy_before_running(distill, monkeypatch):
    harness, local, root = distill
    blob = await harness.call("blob_put", {
        **REGISTRATION, "content_b64": base64.b64encode(make_pdf(root / "transition.pdf").read_bytes()).decode(),
        "sensitivity": "public",
    })
    aid = (await harness.call("artifact_create", {
        "kind": "note", "title": TITLE, "content": SECRET, "metadata": {"source_blob": blob["blob_id"]},
    }))["id"]
    with monkeypatch.context() as patch:
        patch.setattr(harness.agent, "_kick_distill_worker", lambda: None)
        queued = await harness.call("distill_many", {"profile": "deed", "ids": [aid]}, origin="mcp")
        assert queued["items"] == 1
    await harness.call("blob_set_sensitivity", {
        "blob_id": blob["blob_id"], "sensitivity": "private", "reason": "Withdrawn",
    })

    def should_not_submit(_):
        pytest.fail("untrusted job sent private content to inference")

    dispatcher(monkeypatch, local, should_not_submit)
    finished = asyncio.Event()
    save = local.distill_job_finish

    async def finish(item, result):
        saved = await save(item, result)
        finished.set()
        return saved

    monkeypatch.setattr(local, "distill_job_finish", finish)
    harness.agent._kick_distill_worker()
    await asyncio.wait_for(finished.wait(), timeout=2)
    status = await harness.call("distill_status", queued)
    assert status["items"][0]["error"]["code"] == "not_found"


async def test_bus_only_backend_does_not_expose_unresolved_derived_artifact(blob_agent):
    harness, _, _ = blob_agent
    original = harness.agent._backend
    derived = {"id": "art_derived", "kind": "note", "title": TITLE, "source_artifacts": ["art_source"]}

    def bus(_):
        return httpx.Response(200, json={"artifact": derived, "text": SECRET})

    async with httpx.AsyncClient(transport=httpx.MockTransport(bus)) as client:
        harness.agent.set_backend(BusBackedArtifactStore("http://bus.invalid", client=client))
        try:
            args = {"id": derived["id"]}
            assert (await harness.call("artifact_get", args))["text"] == SECRET
            denied = await harness.call("artifact_get", args, origin="mcp")
            assert denied["text"] is None and denied["redacted"] == "private"
            assert_hidden(denied)
        finally:
            harness.agent.set_backend(original)
