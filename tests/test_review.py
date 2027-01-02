from __future__ import annotations

import re
from contextlib import contextmanager
from html import unescape

import httpx
import pytest

from store.docs.retrieve import wire_size
from store.local_store import LocalArtifactStore
from store.review.delivery import Delivery
from store.review.items import Invalid, Stale
from store.review.ledger import Ledger
from store.viewer.review_site import ReviewSite
from store.viewer.server import ViewerServer
from store.viewer.state import SessionRegistry
from tests.test_blob_core import REGISTRATION, blob_agent, make_pdf


def proposal(item_id="fake-1", score=.4):
    return {"item_id": item_id, "owner_agent": "fake-owner", "kind": "person", "title": "Check the name",
            "confidence": score, "status": "pending", "summary": "Read the inscription", "created_at": 123,
            "fields": {"name": "A. Stone", "year": 1893}, "sources": [],
            "actions": ["confirm", "reject", "edit", "defer"],
            "field_schema": {"type": "object", "properties": {"name": {"type": "string", "minLength": 1}}}}


@pytest.fixture
def ledger(tmp_path):
    local = LocalArtifactStore(str(tmp_path / "review.db"))
    now = [1000.0]

    @contextmanager
    def connect():
        with local._lock:
            yield local._connect()

    result = Ledger(connect, clock=lambda: now[0])
    yield result, now
    with connect() as conn:
        conn.close()


def decide(ledger, item_id="fake-1", verdict_id="verdict-1", action="confirm", reviewer="Alex", **overrides):
    state = ledger.get(item_id)
    args = {"expected_status": state["status"], "expected_version": state["version"],
            "action": action, "verdict_id": verdict_id, "edited_fields": {}, "note": "Read the record", "reviewer": reviewer}
    return ledger.decide(item_id, **(args | overrides))


@pytest.mark.asyncio
async def test_publish_open_and_builtin_ocr_edit(blob_agent):
    harness, root, _ = blob_agent
    path = make_pdf(root / "scan.pdf", pages=2)
    registered = await harness.call("blob_put", {**REGISTRATION, "path": str(path)})
    recipe = {"blob_id": registered["blob_id"], "extractor": "synthetic-ocr", "extractor_version": "1"}
    text = "A. Stane signed."
    original_page = {"page_no": 2, "text": text, "confidence": .24, "needs_review": True,
                     "low_confidence_words": [{"text": "Stane", "prob": .2, "start": 3, "end": 8, "alternatives": ["Stone"]}]}
    original = await harness.call("doc_publish_extraction", {**recipe, "model": "demo", "pages": [original_page]})
    assert (await harness.call("review_open", {}))["error"]["code"] == "unavailable"
    harness.agent._reviewer = "Configured Reviewer"
    assert (await harness.call("review_publish", {"items": [proposal()]}))["items"][0]["version"] == 1
    data = await harness.call("review_list", {})
    assert [item["owner_agent"] for item in data["items"]] == ["store-ocr", "fake-owner"]
    assert data["counts"] == {"low": 2, "medium": 0, "high": 0}
    item = data["items"][0]
    assert item["fields"] == {}
    with_text = await harness.call("review_list", {"owner_agent": "store-ocr", "include_text": True})
    assert with_text["items"][0]["fields"] == {"text": text}
    entry = (await harness.call("review_open", {}))["url"]
    async with httpx.AsyncClient() as browser:
        assert (await browser.get(entry)).status_code == 200
        base = entry.partition("?")[0]
        href = f"{base}/item/{item['item_id']}"
        shown = await browser.get(href)
        assert shown.status_code == 200 and "<mark " in shown.text and ">Stane</mark>" in shown.text
        preview = re.search(r'<img class="source" src="([^"]+)"', shown.text)
        assert preview is not None
        source = unescape(preview[1])
        assert source == f"/blob/{registered['blob_id']}/thumb?page=2&max_px=1024"
        thumb = await browser.get(base.removesuffix("/review") + source)
        assert thumb.status_code == 200 and thumb.headers["content-type"] == "image/jpeg"
        assert thumb.content.startswith(b"\xff\xd8\xff")
        body = {**hidden(shown.text), "action": "edit", "text:text": "A. Stone signed."}
        assert (await browser.post(href, data=body)).status_code == 303
    assert (await harness.call("review_list", {"owner_agent": "store-ocr", "status": "edited"}))["items"][0]["fields"] == {}
    cached = await harness.call("doc_extraction_get", recipe)
    assert cached["version_id"] == original["version_id"]
    assert cached["pages"][0] == {**original_page, "model": "demo", "review_correction": {
        "verdict_id": body["verdict_id"], "text": "A. Stone signed.", "reviewer": "Configured Reviewer",
        "decided_at": cached["pages"][0]["review_correction"]["decided_at"],
    }}
    assert "review_correction" not in (await harness.call("doc_extraction_get", {
        **recipe, "include_review_corrections": False,
    }))["pages"][0]
    await harness.call("doc_publish_extraction", {**recipe, "model": "demo", "pages": [{
        "page_no": 2, "text": "A different reading", "confidence": .3, "needs_review": True,
    }]})
    assert "review_correction" not in (await harness.call("doc_extraction_get", recipe))["pages"][0]
    assert (await harness.call("review_list", {"owner_agent": "store-ocr", "status": "pending"}))["items"][0]["item_id"] != item["item_id"]


def hidden(html):
    return dict(re.findall(r'type="hidden" name="([^"]+)" value="([^"]*)"', html))


def test_browser_session_csrf_stale_replay_and_no_external_assets(ledger):
    store, _ = ledger
    high = proposal("high", .95)
    high["fields"]["suffix"] = None
    high["field_schema"]["properties"].update(middle={"type": "string", "minLength": 1},
                                                suffix={"type": ["string", "null"]})
    store.publish([proposal(), high])
    site = ReviewSite(store, "Alex", wake=lambda: None, get_artifact=lambda _: None)
    server = ViewerServer(host="127.0.0.1", port=0, registry=SessionRegistry(), review=site)
    server.start()
    try:
        with httpx.Client(base_url=server.base_url) as browser, httpx.Client(base_url=server.base_url) as other:
            route = "/review/item/fake-1"
            entry = server.access_url("/review")
            assert browser.get(entry).status_code == 200
            assert other.get(entry).status_code == 200
            queue = browser.get("/review?owner_agent=fake-owner&kind=person&band=low")
            assert 'fake-1' in queue.text and '/review/item/high' not in queue.text
            page = browser.get(route)
            other_page = other.get(route)
            csrf = hidden(page.text)
            assert "cdn" not in page.text and "default-src 'none'" in page.headers["content-security-policy"]
            assert page.headers.get_list("Referrer-Policy") == ["same-origin"]
            assert "Set-Cookie" not in page.headers  # The queue and detail tab share their session.
            data = {**csrf, "action": "defer", "reviewer": "Spoofed"}
            assert browser.post(route, data={**data, "csrf": "wrong"}).status_code == 403
            assert other.post(route, data=data).status_code == 403
            assert browser.post(route, data=data, headers={"Origin": "http://cross-origin.example"}).status_code == 403
            assert browser.get("/review", headers={"Host": "rebind.example"}).status_code == 403
            assert browser.post(route, data=data, headers={"Origin": "null"}).status_code == 403
            same_origin = {"Origin": server.base_url}
            # In a browser, both cookies can be set by concurrent first loads.
            browser.cookies.update(other.cookies)
            assert browser.post(route, data=data, headers=same_origin).status_code == 303
            assert browser.post(route, data=data, headers=same_origin).status_code == 303
            stale = browser.post(route, data={**hidden(other_page.text), "action": "reject"}, headers=same_origin)
            assert stale.status_code == 409 and "deferred (version 2)" in stale.text
            deferred = browser.get(route)
            assert browser.post(route, data={**hidden(deferred.text), "action": "reject"}).status_code == 303
            assert [v["action"] for v in store.history(item_id="fake-1", reviewer="Alex")["verdicts"]] == ["reject", "defer"]
            assert store.get("fake-1")["status"] == "rejected"
            assert "No verdicts yet" in other.get("/review/history?reviewer=Spoofed").text
            editable = browser.get("/review/item/high")
            assert 'name="optional-text:middle"' in editable.text and 'name="json:suffix"' in editable.text
            edit = {**hidden(editable.text), "action": "edit", "text:name": "Ada Stone",
                    "optional-text:middle": "", "json:suffix": "null"}
            assert browser.post("/review/item/high", data=edit, headers=same_origin).status_code == 303
            assert store.history(item_id="high")["verdicts"][0]["edited_fields"] == {"name": "Ada Stone", "suffix": None}
    finally:
        server.shutdown()


@pytest.mark.asyncio
async def test_delivery_backoff_stale_and_permanent_manual_retry(ledger):
    store, now = ledger
    store.publish([proposal()])
    sent = []
    outcomes = iter([ConnectionError(), {"applied": False, "error": {"code": "unavailable", "message": "maintenance"}},
                     {"applied": False, "error": {"code": "stale", "message": "the source changed"}},
                     {"applied": False, "error": {"code": "permanent", "message": "catalog locked"}}, {"applied": True}])

    async def bus(**kwargs):
        sent.append(kwargs)
        result = next(outcomes)
        if isinstance(result, Exception):
            raise result
        return {"result": result, "trace_id": "synthetic"}

    decide(store)
    delivery = Delivery(store, bus)
    assert await delivery.once() == 0
    pending = store.history(item_id="fake-1")["verdicts"][0]
    assert (pending["delivery_status"], pending["attempted"], pending["next_attempt"]) == ("pending", 1, 1005.)
    assert await delivery.once() == 5
    now[0] = 1005.
    assert await delivery.once() == 0
    assert await delivery.once() == 10
    now[0] += 10
    assert await delivery.once() == 0
    assert await delivery.once() is None
    stale = store.history(item_id="fake-1")["verdicts"][0]
    assert (stale["delivery_status"], stale["error_message"]) == ("stale", "the source changed")
    queued, = store.queue(status="open")["items"]
    assert (queued["status"], queued["version"]) == ("needs_review", 3)
    assert {call["args"]["verdict"]["verdict_id"] for call in sent} == {"verdict-1"}
    assert sent[0]["agent_id"] == "fake-owner" and sent[0]["operation"] == "review_apply"
    assert sent[0]["args"]["verdict"]["previous"]["fields"] == proposal()["fields"]
    store.publish([{**proposal(), "expected_version": 3}])
    decide(store, verdict_id="new", action="reject")
    assert await delivery.once() == 0
    assert await delivery.once() is None
    failed = store.history(item_id="fake-1")["verdicts"][0]
    assert (failed["delivery_status"], failed["error_message"]) == ("failed", "catalog locked")

    site = ReviewSite(store, "Alex", wake=lambda: None, get_artifact=lambda _: None)
    server = ViewerServer(host="127.0.0.1", port=0, registry=SessionRegistry(), review=site)
    server.start()
    try:
        async with httpx.AsyncClient(base_url=server.base_url) as browser:
            assert (await browser.get(server.access_url("/review"))).status_code == 200
            item = await browser.get("/review/item/fake-1")
            history = await browser.get("/review/history?item_id=fake-1")
            assert "catalog locked" in item.text and "catalog locked" in history.text
            assert (await browser.post("/review/verdict/new/retry", data={"csrf": "wrong"})).status_code == 403
            assert (await browser.post("/review/verdict/new/retry", data=hidden(item.text))).status_code == 303
    finally:
        server.shutdown()
    assert await delivery.once() == 0
    assert sent[-1]["args"]["verdict"] == sent[-2]["args"]["verdict"]
    assert store.history(item_id="fake-1")["verdicts"][0]["delivery_status"] == "delivered"


def test_latest_delivered_verdict_disables_manual_retry_of_older_failure(ledger):
    store, _ = ledger
    store.publish([proposal()])
    decide(store, action="defer")
    (seq, attempted, _), _ = store.due()
    store.record_delivery(seq, attempted, "permanent")
    decide(store, verdict_id="later", action="confirm")
    (seq, attempted, _), _ = store.due()
    store.record_delivery(seq, attempted, None)
    with pytest.raises(Invalid, match="newer delivered"):
        store.retry("verdict-1")
    assert store.due() == (None, None)


def test_queue_byte_trim_preserves_order_and_cursor(ledger):
    store, _ = ledger
    proposals = [proposal("least", .13), proposal("middle", .28), proposal("most", .8)]
    for item in proposals:
        item["summary"] = "é" * 600
    store.publish(proposals)
    full = store.queue()
    budget = max(wire_size({**full, "items": [item]}) for item in full["items"])
    first = store.queue(byte_limit=budget)
    assert first["counts"] == full["counts"] and first["next_offset"] == 1
    assert wire_size(first) <= budget
    second = store.queue(offset=first["next_offset"], byte_limit=budget)
    assert [i["item_id"] for i in first["items"] + second["items"]] == ["least", "middle"]
    last = store.queue(offset=second["next_offset"], byte_limit=budget)
    assert [i["item_id"] for i in last["items"]] == ["most"] and last["next_offset"] is None


def test_field_schema_distinguishes_property_names_from_keywords(ledger):
    store, _ = ledger
    item = proposal()
    item["field_schema"]["properties"]["pattern"] = {"type": "string", "enum": ["stripe", "plain"]}
    store.publish([item])
    assert decide(store, action="edit", edited_fields={"pattern": "stripe"})["edited_fields"] == {"pattern": "stripe"}
    item["field_schema"]["properties"]["pattern"]["pattern"] = "^s"
    with pytest.raises(Invalid, match="regex"):
        store.publish([item])


def test_schema_edits_stale_publish_and_calibration(ledger):
    store, _ = ledger
    store.publish([proposal()])
    with pytest.raises(Invalid):
        decide(store, action="edit", edited_fields={"year": 1900})
    with pytest.raises(Invalid):
        decide(store, action="edit", edited_fields={"name": ""})
    decide(store, action="edit", edited_fields={"name": "A. Stone Jr."})
    assert store.get("fake-1")["fields"] == proposal()["fields"]
    with pytest.raises(Stale) as stale:
        store.publish([{**proposal(), "expected_version": 1}])
    assert stale.value.current["status"] == "edited"
    assert store.publish([proposal()])[0]["status"] == "edited"
    for reviewer, action, version in (("Bea", "edit", 2), ("Cai", "reject", 4), ("Dee", "defer", 6)):
        store.publish([{**proposal(), "expected_version": version}])
        decide(store, reviewer=reviewer, action=action, verdict_id=reviewer,
               edited_fields={"name": "A. Stone Jr."} if action == "edit" else {})
    assert store.calibration() == [{"kind": "person", "band": "low", "agreements": 1, "pairs": 3, "rate": 1 / 3}]
