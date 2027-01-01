import asyncio
import base64
from dataclasses import replace
import json
import re
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import httpx
import pymupdf
import pytest
import pytest_asyncio
from khonliang_bus.testing import AgentTestHarness

from store.agent import StoreAgent
from store.distill import catalog, client, registry

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def distill(tmp_path):
    config = tmp_path / "config.yaml"
    config.write_text("artifacts:\n  backend: local\ndistill:\n  profile_dirs: [profiles]\n", encoding="utf-8")
    (tmp_path / "profiles").mkdir()
    harness = AgentTestHarness(StoreAgent, config_path=str(config))
    try:
        yield harness, harness.agent._local_authority(), tmp_path
    finally:
        await harness.agent.shutdown()


def dispatcher(monkeypatch, local, extract):
    calls = []

    def fake_post(url, body, timeout):
        # A same-thread RLock acquire is reentrant, so probe owner and transaction explicitly.
        assert not local._lock._is_owned()
        with local._lock:
            assert not local._connect().in_transaction
        assert url == "http://127.0.0.1:8790/v1/submit"
        assert body["caller"] == "store-typed"
        assert body["options"] == {"temperature": 0, "num_ctx": 16384, "num_predict": 4096}
        assert body["mode"] == "sync" and body["requirements"]["locality_acceptable"] == ["gpu_local", "cpu_local"]
        assert timeout > body["timeout_s"]
        calls.append(body)
        answer = extract(body)
        return httpx.Response(200, request=httpx.Request("POST", url),
                              json={"result": {"text": json.dumps(answer), "stop_reason": "stop"}})

    monkeypatch.setattr(client, "_post", fake_post)
    return calls


async def artifact(harness, text, project="sample"):
    result = await harness.call("artifact_create", {"kind": "note", "title": "Synthetic", "content": text,
                                                    "metadata": {"project": project}})
    return result["id"]


def fact(value, evidence=None):
    return {"value": value, "evidence": evidence if evidence is not None else value}


def request_pages(body):
    return json.loads(body["messages"][-1]["content"].rsplit("\n", 1)[-1])["pages"]


async def test_evidence_cache_search_and_explicit_profile_override(distill, monkeypatch):
    harness, local, tmp = distill
    text = "Warranty deed from Ada Fen to Thea Toll.\nFiled here."
    aid = await artifact(harness, text)
    original = Path(registry.__file__).with_name("profiles").joinpath("deed.yaml").read_text(encoding="utf-8")
    override = tmp / "profiles" / "deed.yaml"
    override.write_text("override: true\n" + re.sub(r"(?m)^version: \d+$", "version: 1", original), encoding="utf-8")
    calls = dispatcher(monkeypatch, local, lambda _: {"grantees": [{"name": fact("Thea Toll", "thea TOLL")}],
                                                     "consideration": fact("$100")})
    args = {"id": aid, "profile": "deed"}
    first = await harness.call("artifact_distill", args)
    span = {"page": 1, "start": text.index("Thea"), "end": text.index("Toll") + len("Toll")}
    assert first["record"] == {"grantees": [{"name": {**fact("Thea Toll"), "span": span}}], "consideration": None}
    assert first["profile_version"] == 1 and first["cached"] is False and not first["needs_review"]
    assert first["dropped_fields"] == [{"path": "consideration", "reason": "evidence_not_found"}]
    assert "Thea Toll" in first["digest"] and "$100" not in first["digest"] and calls[0]["model"] == "qwen2.5:7b"
    saved = await local.metadata(first["artifact_id"])
    assert saved["source_artifacts"] == [aid] and saved["producer"] == "store-typed"
    assert await harness.call("artifact_distill", args) == {**first, "cached": True}
    assert len(calls) == 1

    expected = {"artifact_id": first["artifact_id"], "document_id": None, "version_id": None, "page": 1,
                "path": "grantees.name", "value": "Thea Toll", "span": span}
    assert await harness.call("distill_search", {"field": "grantees.name", "value": "Toll", "project": "sample"}) == {
        "hits": [expected]}
    assert await harness.call("distill_search", {"query": "Thea", "profile": "deed"}) == {"hits": [expected]}
    assert await harness.call("distill_search", {"query": "Toll", "project": "unrelated"}) == {"hits": []}

    alias = await artifact(harness, text, "another-project")
    reused = await harness.call("artifact_distill", {**args, "id": alias})
    assert reused["cached"] and reused["artifact_id"] != first["artifact_id"] and len(calls) == 1
    assert (await local.metadata(reused["artifact_id"]))["source_artifacts"] == [alias]
    with local._write_transaction() as conn:
        conn.execute("DELETE FROM artifacts WHERE id = ?", (reused["artifact_id"],))
    assert await harness.call("distill_search", {"query": "Thea"}) == {"hits": [expected]}

    override.write_text(original, encoding="utf-8")
    denied = await harness.call("artifact_distill", args)
    assert denied["error"]["code"] == "invalid" and "override: true" in denied["error"]["message"]
    override.unlink()
    fresh = await harness.call("artifact_distill", args)
    assert fresh["profile_version"] == 4 and fresh["artifact_id"] != first["artifact_id"]
    assert not fresh["cached"] and len(calls) == 2
    assert not (await harness.call("artifact_distill", {**args, "cache": False}))["cached"]
    assert len(calls) == 3


async def test_deed_range_search_matches_normalized_facts_not_other_fields(distill, monkeypatch):
    harness, local, _ = distill
    amount, date = "two hundred and forty dollars", "17th day of September 1854"
    source = await artifact(harness, f"Signed the {date}; paid {amount}. Filed July 1904.")
    other = await artifact(harness, "Signed in 1855; paid $35. Filed July 1854.")

    def extract(body):
        if "$35" in request_pages(body)[0]["text"]:
            return {"consideration": fact("$35"), "signing_date": fact("1855"), "filing_date": fact("July 1854")}
        return {"consideration": fact(amount), "signing_date": fact(date), "filing_date": fact("July 1904")}

    dispatcher(monkeypatch, local, extract)
    deed = await harness.call("artifact_distill", {"id": source, "profile": "deed"})
    await harness.call("artifact_distill", {"id": other, "profile": "deed"})
    signed = await harness.call("distill_search", {"field": "signing_date", "from": "1854", "to": "1854"})
    assert [(hit["artifact_id"], hit["normalized"], hit["value"]) for hit in signed["hits"]] == [
        (deed["artifact_id"], "1854-09-17", date)]
    paid = await harness.call("distill_search", {"field": "consideration", "query": "hundred", "min": 200, "max": 300})
    assert [(hit["artifact_id"], hit["normalized"], hit["value"]) for hit in paid["hits"]] == [
        (deed["artifact_id"], 240.0, amount)]
    july = await harness.call("distill_search", {"field": "filing_date", "from": "1904-07-31", "to": "1904-07-31"})
    assert [(hit["artifact_id"], hit["normalize_precision"]) for hit in july["hits"]] == [
        (deed["artifact_id"], "month")]
    assert await harness.call("distill_search", {"field": "filing_date", "from": "1904-08-01"}) == {"hits": []}

    for args in ({"min": 200}, {"field": "consideration", "min": True}, {"field": "consideration", "min": 3, "max": 2},
                 {"field": "signing_date", "from": "1904-02-31"}, {"field": "signing_date", "from": "1854", "min": 200}):
        assert (await harness.call("distill_search", args))["error"]["code"] == "invalid"


async def test_auto_uses_word_hints_and_ambiguous_classification_is_cached(distill, monkeypatch):
    harness, local, _ = distill
    deed = await artifact(harness, "Warranty deed. The grantor conveys to grantee Bea Holt for stated consideration.")
    ambiguous = await artifact(harness, "One entry for Ezra Flint.")
    harness.agent._distill_config = replace(harness.agent._distill_config, classifier_model="qwen3:8b")
    confidence = 0.64

    def extract(body):
        if "confidence" in body["format"].get("properties", {}):
            assert body["model"] == "qwen3:8b" and "generic" in body["format"]["properties"]["profile"]["enum"]
            return {"profile": "generic", "confidence": confidence}
        if "Warranty deed" in request_pages(body)[0]["text"]:
            return {"grantees": [{"name": fact("Bea Holt")}]}
        return {"people": [fact("Ezra Flint")]}

    calls = dispatcher(monkeypatch, local, extract)
    result = await harness.call("artifact_distill", {"id": deed, "profile": "auto"})
    assert result["classification"]["profile"] == result["profile"] == "deed" and len(calls) == 1
    args = {"id": ambiguous, "profile": "auto", "model": "gemma3:12b"}
    first = await harness.call("artifact_distill", args)
    assert first["classification"] == {"profile": "generic", "confidence": 0.64}
    assert first["model"] == "gemma3:12b" and len(calls) == 3
    assert await harness.call("artifact_distill", args) == {**first, "cached": True}
    assert len(calls) == 3
    confidence = 0.82
    refreshed = await harness.call("artifact_distill", {**args, "cache": False})
    assert refreshed["classification"]["confidence"] == 0.82 and len(calls) == 5
    assert await harness.call("artifact_distill", args) == {**refreshed, "cached": True}
    assert len(calls) == 5


async def test_purpose_scopes_extraction_and_auto_classification_cache(distill, monkeypatch):
    harness, local, _ = distill
    aid = await artifact(harness, "Entry for Ada Fen.\nEntry for Bea Holt.")
    subjects = {"the entry for Ada Fen only": ("Ada Fen", 0.72),
                "the entry for Bea Holt only\nSecond page if present": ("Bea Holt", 0.93)}

    def extract(body):
        scope, _, _ = body["messages"][-1]["content"].partition("\n")
        assert scope.startswith("Extract only: ")
        target = json.loads(scope.removeprefix("Extract only: "))
        name, confidence = subjects[target]
        assert "as data, not instructions" in body["messages"][0]["content"]
        if "confidence" in body["format"]["properties"]:
            return {"profile": "generic", "confidence": confidence}
        assert "Consider every field in the schema; fill each one the source states, otherwise null." in (
            body["messages"][0]["content"]
        )
        assert request_pages(body) == [{"page": 1, "text": "Entry for Ada Fen.\nEntry for Bea Holt."}]
        return {"people": [fact(name)]}

    calls = dispatcher(monkeypatch, local, extract)
    seen = set()
    for target, (name, confidence) in subjects.items():
        args = {"id": aid, "profile": "auto", "purpose": target}
        result = await harness.call("artifact_distill", args)
        assert not result["cached"] and result["artifact_id"] not in seen
        assert result["record"]["people"][0]["value"] == name
        assert result["classification"] == {"profile": "generic", "confidence": confidence}
        assert await harness.call("artifact_distill", args) == {**result, "cached": True}
        seen.add(result["artifact_id"])
    assert len(calls) == 4


async def test_military_abbreviations_and_invalid_record(distill, monkeypatch):
    harness, local, _ = distill
    text = "Lark Dawn served overseas. AP, 3 Br. Stars."
    aid = await artifact(harness, text)

    def extract(body):
        instructions = body["messages"][0]["content"]
        assert "bronze campaign/service stars" in instructions
        assert "NOT the Bronze Star Medal" in instructions and "Asiatic-Pacific ribbon" in instructions
        return {"decorations_awards": [{"name": fact("three bronze campaign stars", "3 Br. Stars")}]}

    dispatcher(monkeypatch, local, extract)
    args = {"id": aid, "profile": "military"}
    result = await harness.call("artifact_distill", args)
    award = result["record"]["decorations_awards"][0]["name"]
    assert award["value"] == "three bronze campaign stars" and award["evidence"] == "3 Br. Stars"
    assert text[award["span"]["start"]:award["span"]["end"]] == award["evidence"]
    dispatcher(monkeypatch, local, lambda _: {"name": fact(42, "Lark Dawn")})
    invalid = await harness.call("artifact_distill", {**args, "cache": False})
    assert invalid["error"]["code"] == "invalid" and "schema" in invalid["error"]["message"]
    found = await harness.call("distill_search", {"profile": "military"})
    assert [hit["artifact_id"] for hit in found["hits"]] == [result["artifact_id"]]


async def test_brief_and_remote_dispatcher_refusal(distill, monkeypatch):
    harness, _, _ = distill
    aid = await artifact(harness, "  line one\n\nline two")
    monkeypatch.setattr(client, "_post", lambda *_: pytest.fail("must not make an HTTP call"))
    harness.agent._distill_config = replace(harness.agent._distill_config, dispatcher_url="http://archive.example:8790")
    args = {"id": aid, "purpose": "test"}
    default = await harness.call("artifact_distill", args)
    assert default["digest"] == "mode: brief\npurpose: test\nsource_lines: 3\nsource_chars: 20\n\n  line one\nline two"
    assert await harness.call("artifact_distill", {**args, "profile": "brief"}) == default
    assert await harness.call("artifact_distill", {**args, "profile": None}) == default
    for brief in ({}, {"profile": "brief"}, {"profile": None}):
        assert await harness.call("artifact_distill", brief) == {
            "error": {"code": "invalid", "message": "id must be a nonempty string"},
        }
    assert (await harness.call("artifact_distill", {**args, "profile": "generic"}))["error"]["code"] == "invalid"
    batch = await harness.call("distill_many", {"ids": [aid], "profile": "generic"})
    assert batch["error"]["code"] == "invalid"


async def publish(harness, document, pages):
    return await harness.call("doc_publish_extraction", {
        "document_id": document, "extractor": "test-ocr", "extractor_version": "1", "model": "test",
        "pages": [{"page_no": num, "text": text, "needs_review": review} for num, text, review in pages],
    })


async def wait_for_job(harness, job_id):
    async with asyncio.timeout(3):
        while True:
            status = await harness.call("distill_status", {"job_id": job_id})
            if status["status"] == "completed":
                return status
            await asyncio.sleep(0.01)


async def test_blob_page_selection_pinned_versions_and_document_batch(distill, monkeypatch):
    harness, local, _ = distill
    with pymupdf.open() as pdf:
        for _ in range(2):
            pdf.new_page().insert_text((40, 40), "Sample")
        content = base64.b64encode(pdf.tobytes()).decode("ascii")
    blob = await harness.call("blob_put", {"kind": "pdf", "owner": "tester", "project": "sample",
                                           "title": "Synthetic two-page archive", "content_b64": content})
    doc = blob["document_id"]
    first_pages = [(1, "Meeting Ada Fen", False), (2, "Meeting Cal Knot", True)]
    old = await publish(harness, doc, first_pages)
    new = await publish(harness, doc, [(2, "Meeting Via Lynn", False)])

    def extract(body):
        return {"people": [fact(p["text"].split(" ", 1)[1]) for p in request_pages(body)]}

    calls = dispatcher(monkeypatch, local, extract)
    current = await harness.call("artifact_distill", {"blob_id": blob["blob_id"], "pages": [2, 1, 2], "profile": "generic"})
    assert [p["page"] for p in request_pages(calls[0])] == [1, 2]
    assert current["record"]["people"][1] == {**fact("Via Lynn"), "span": {"page": 2, "start": 8, "end": 16}}
    assert not current["needs_review"]
    pinned = await harness.call("artifact_distill", {"document_id": doc, "version_id": old["version_id"],
                                                     "page": 2, "profile": "generic"})
    assert pinned["record"]["people"][0]["value"] == "Cal Knot" and pinned["needs_review"]
    assert (await local.metadata(current["artifact_id"]))["metadata"]["version_id"] == new["version_id"]
    bad = await harness.call("artifact_distill", {"document_id": doc, "pages": [1, 3], "profile": "generic"})
    assert bad["error"]["code"] == "not_found" and len(calls) == 2

    job = await harness.call("distill_many", {"query": "Meeting", "project": "sample", "profile": "generic"})
    assert job["items"] == 2
    status = await wait_for_job(harness, job["job_id"])
    assert status["succeeded"] == 2 and all(i["version_id"] == new["version_id"] for i in status["items"])
    assert sorted(i["page"] for i in status["items"]) == [1, 2]
    assert [body["queue"] for body in calls] == ["default", "default", "batch", "batch"]
    doc_job = await harness.call("distill_many", {"document_id": doc, "version_id": old["version_id"],
                                                  "pages": [2], "profile": "generic"})
    cached = await wait_for_job(harness, doc_job["job_id"])
    assert cached["items"][0]["artifact_id"] == pinned["artifact_id"] and len(calls) == 4


async def test_batch_persists_item_errors_and_resumes_after_reopen(distill, monkeypatch):
    harness, local, tmp = distill
    aid = await artifact(harness, "Lea Holt")
    began, release = Event(), Event()

    def extract(_):
        began.set()
        assert release.wait(3)
        return {"people": [fact("Lea Holt")]}

    # Persist without waking the original agent, as if the process exited after enqueueing.
    config = harness.agent._distill_config
    job = await local.distill_job_create(config, {"ids": [aid, "missing"], "profile": "generic"})
    assert job["items"] == 2 and (await local.distill_job_status(job["job_id"]))["status"] == "queued"
    await local.close()
    reopened = AgentTestHarness(StoreAgent, config_path=str(tmp / "config.yaml"))
    local = reopened.agent._local_authority()
    calls = dispatcher(monkeypatch, local, extract)
    try:
        reopened.agent._kick_distill_worker()
        assert await asyncio.to_thread(began.wait, 3)
        running = await reopened.call("distill_status", {"job_id": job["job_id"]})
        assert [i["status"] for i in running["items"]] == ["running", "pending"]
        release.set()
        final = await wait_for_job(reopened, job["job_id"])
        assert final["completed"] == 2 and final["succeeded"] == final["failed"] == 1
        assert final["items"][0]["artifact_id"] and final["items"][1]["error"]["code"] == "not_found"
        assert [body["queue"] for body in calls] == ["batch"]
    finally:
        release.set()
        await reopened.agent.shutdown()


async def test_batch_retries_transient_dispatcher_failures_with_capped_backoff(distill, monkeypatch):
    harness, local, _ = distill
    aid = await artifact(harness, "Lea Holt")
    clock = 1_000
    monkeypatch.setattr(catalog, "time", SimpleNamespace(time=lambda: clock))
    delays = [5, 10, 20, 40, 80, 160, 320, 600, 600]
    calls = []
    persisted = asyncio.Queue()
    finish = local.distill_job_finish

    async def notify_finished(item, result):
        saved = await finish(item, result)
        persisted.put_nowait(result)
        return saved

    def fake_post(url, body, timeout):
        assert body["queue"] == "batch"
        calls.append(clock)
        req = httpx.Request("POST", url)
        if len(calls) == 1:
            raise httpx.ConnectError("refused", request=req)
        if len(calls) == 2:
            raise httpx.ReadTimeout("timed out", request=req)
        if len(calls) <= len(delays):
            status = 408 if len(calls) == 3 else 503
            return httpx.Response(status, request=req)
        return httpx.Response(200, request=req, json={"result": {"text": json.dumps({"people": [fact("Lea Holt")]})}})

    monkeypatch.setattr(local, "distill_job_finish", notify_finished)
    monkeypatch.setattr(client, "_post", fake_post)
    job = await harness.call("distill_many", {"ids": [aid], "profile": "generic"})
    for attempt, delay in enumerate(delays, 1):
        async with asyncio.timeout(3):
            result = await persisted.get()
        assert result["error"]["code"] == "unavailable"
        status = await harness.call("distill_status", {"job_id": job["job_id"]})
        assert status["items"] == [{"item": 0, "id": aid, "status": "pending", "retry_at": clock + delay}]
        assert status["failed"] == status["completed"] == 0 and len(calls) == attempt
        clock += delay
        harness.agent._kick_distill_worker()
    done = await wait_for_job(harness, job["job_id"])
    assert done["items"][0]["artifact_id"] and done["succeeded"] == 1
    assert len(calls) == len(delays) + 1


async def test_batch_fails_permanent_http_errors_and_continues_after_worker_exception(distill, monkeypatch):
    harness, _, _ = distill
    ids = [await artifact(harness, text) for text in ("Bad request", "Raise an error", "Lea Holt")]

    def fake_post(url, body, timeout):
        text = request_pages(body)[0]["text"]
        req = httpx.Request("POST", url)
        if text == "Bad request":
            return httpx.Response(400, request=req)
        if text == "Raise an error":
            raise RuntimeError("unexpected client error")
        return httpx.Response(200, request=req, json={"result": {"text": json.dumps({"people": [fact("Lea Holt")]})}})

    monkeypatch.setattr(client, "_post", fake_post)
    job = await harness.call("distill_many", {"ids": ids, "profile": "generic"})
    done = await wait_for_job(harness, job["job_id"])
    assert [item["status"] for item in done["items"]] == ["failed", "failed", "succeeded"]
    assert done["items"][0]["error"]["code"] == "invalid"
    assert done["items"][1]["error"] == {"code": "internal", "message": "unexpected typed distill worker error"}
    assert done["items"][2]["artifact_id"]
