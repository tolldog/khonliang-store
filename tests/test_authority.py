"""Store authority skill and on-disk migration regressions."""

import asyncio
import base64
import hashlib
import sqlite3
import time
import uuid
from types import SimpleNamespace

import pytest
import pytest_asyncio
from khonliang_bus.testing import AgentTestHarness

from store.agent import StoreAgent
from store.artifacts import operator_import_signature
from store.composite import CompositeArtifactBackend
from store.local_store import LocalArtifactStore, _SCHEMA
from store.schema import _LIFECYCLE, _IDEMPOTENCY


pytestmark = pytest.mark.asyncio
_SECRET = "operator import regression secret"
_TIME = "2026-04-01 00:00:00"


@pytest_asyncio.fixture
async def authority(tmp_path):
    local = LocalArtifactStore(str(tmp_path / "artifacts.db"))
    harness = AgentTestHarness(StoreAgent)
    fallback = harness.agent.set_backend(local)
    try:
        yield harness, local
    finally:
        await harness.agent.shutdown()
        await fallback.close()


def import_row(artifact_id, text, **fields):
    if isinstance(text, bytes):
        raw = text
        payload = {"content_b64": base64.b64encode(raw).decode("ascii")}
    else:
        raw = text.encode("utf-8")
        payload = {"content": text}
    return {
        "id": artifact_id, "kind": "log", "title": artifact_id,
        "producer": "producer", "session_id": "session", "created_at": _TIME,
        "sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw), **payload, **fields,
    }


def signed(rows, *, dry_run=False, timestamp=None, secret=_SECRET):
    timestamp = int(time.time()) if timestamp is None else timestamp
    nonce = uuid.uuid4().hex
    return {
        "rows": rows, "dry_run": dry_run, "operator_timestamp": timestamp,
        "operator_nonce": nonce,
        "operator_signature": operator_import_signature(secret, rows, dry_run, timestamp, nonce),
    }


async def test_upgrades_and_reopens_legacy_database(tmp_path):
    path = str(tmp_path / "legacy.db")
    conn = sqlite3.connect(path)
    conn.executescript(_SCHEMA)
    conn.execute("INSERT INTO artifacts(id, kind, title, size_bytes, sha256, content) VALUES ('art_old', 'log', 'Old', 1, 'x', 'x')")
    conn.commit()
    conn.close()
    for _ in range(2):
        local = LocalArtifactStore(path)
        assert (await local.metadata("art_old"))["title"] == "Old"
        conn = local._connect()
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 10
        use = conn.execute("SELECT last_access_at, access_count, retention_class, extra FROM artifacts").fetchone()
        assert tuple(use) == (None, 0, None, "{}")
        for table in ("artifact_holds", "artifact_reservations", "store_events", "artifact_idempotency"):
            assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        await local.close()


async def test_migration_keeps_existing_holds_permanent(tmp_path):
    path = str(tmp_path / "protected.db")
    conn = sqlite3.connect(path)
    try:
        conn.executescript(_SCHEMA)
        with conn:
            for statement in (*_LIFECYCLE, *_IDEMPOTENCY):
                conn.execute(statement)
            conn.execute("PRAGMA user_version = 2")
            conn.execute("INSERT INTO artifacts(id, kind, title, size_bytes, sha256, content) VALUES ('art_legacy', 'log', 'Old', 1, 'x', 'x')")
            conn.execute("INSERT INTO artifact_holds VALUES ('art_legacy', 'r', 'saved', 1)")
    finally:
        conn.close()
    local = LocalArtifactStore(path)
    try:
        assert (await local.holds("art_legacy"))["holds"] == [{"holder": "r", "reason": "saved", "created_at": 1}]
        conn = local._connect()
        assert conn.execute("SELECT expires_at FROM artifact_holds").fetchone()[0] is None
        with pytest.raises(sqlite3.IntegrityError, match="artifact is held"), conn:
            conn.execute("DELETE FROM artifacts WHERE id = 'art_legacy'")
    finally:
        await local.close()


async def test_import_authentication_requires_secret_and_fresh_untampered_batch(authority, monkeypatch):
    harness, local = authority
    rows = [import_row("art_legacy", "untrusted")]
    request = signed(rows, dry_run=True)
    monkeypatch.delenv("KHONLIANG_STORE_IMPORT_SECRET", raising=False)
    assert (await harness.call("artifact_import", request))["error"]["code"] == "invalid"
    monkeypatch.setenv("KHONLIANG_STORE_IMPORT_SECRET", _SECRET)
    for rejected in (
        {"rows": rows, "producer": "operator"},
        {**request, "dry_run": False},
        signed(rows, timestamp=int(time.time()) - 301),
        signed(rows, secret="bad-key"),
    ):
        assert (await harness.call("artifact_import", rejected))["error"]["code"] == "invalid"
    assert (await harness.call("artifact_import", request))["rows"] == [{"id": "art_legacy", "status": "imported"}]
    replay = await harness.call("artifact_import", request)
    assert replay["error"]["code"] == "invalid"
    assert "nonce" in replay["error"]["message"]
    assert (await harness.call("artifact_metadata", {"id": "art_legacy"}))["error"]["code"] == "not_found"
    assert local._connect().execute("SELECT count(*) FROM store_events WHERE action = 'import'").fetchone()[0] == 1


async def test_import_is_byte_complete_audited_and_resumable(authority, monkeypatch):
    harness, local = authority
    monkeypatch.setenv("KHONLIANG_STORE_IMPORT_SECRET", _SECRET)
    text = "é\r\n" + "β" * 22_000
    original = import_row(
        "art_legacy_WiTh_CaSe", text, title=" A Title ", ttl="legacy-invalid-ttl",
        content_type="text/markdown", trace_id="trace-id",
        extra={"source_locator": ["x", 1]}, metadata={"a": 1, "b": True}, source_artifacts=["art_ref"],
    )
    binary = import_row("art_binary", b"\x00\xff\x80binary", content_type="application/octet-stream")
    conflict = import_row(original["id"], "different payload")
    bad_hash = {**import_row("art_bad_hash", "bad"), "sha256": "0" * 64}
    bad_size = {**import_row("art_bad_size", "bad"), "size": 4}
    mismatch = {**original, "trace_id": "different"}
    rows = [original, binary, conflict, bad_hash, bad_size, mismatch]
    dry = (await harness.call("artifact_import", signed(rows, dry_run=True)))["rows"]
    assert [r["status"] for r in dry] == ["imported", "imported", "conflict", "conflict", "conflict", "identical"]
    assert (await local.list()) == []
    applied = (await harness.call("artifact_import", signed(rows)))["rows"]
    assert dry == applied
    assert [r["error"]["code"] for r in applied[2:5]] == ["conflict", "invalid", "invalid"]
    assert applied[5]["identical_metadata_differs"] is True
    assert (await harness.call("artifact_import", signed([original, binary])))["rows"] == [
        {"id": original["id"], "status": "identical"}, {"id": binary["id"], "status": "identical"},
    ]
    conn = local._connect()
    for row, expected in [(original, text.encode("utf-8")), (binary, b"\x00\xff\x80binary")]:
        raw, = conn.execute("SELECT CAST(content AS BLOB) FROM artifacts WHERE id = ?", (row["id"],)).fetchone()
        assert raw == expected
    meta = await harness.call("artifact_metadata", {"id": original["id"]})
    for key in ("id", "sha256", "title", "producer", "session_id", "ttl", "created_at", "trace_id", "content_type", "extra", "metadata", "source_artifacts"):
        assert meta[key] == original[key]
    assert meta["size_bytes"] == original["size"]
    assert [r["id"] for r in (await harness.call("artifact_list", {"since": _TIME}))["artifacts"]] == [binary["id"], original["id"]]
    assert conn.execute("SELECT count(*) FROM store_events WHERE action = 'import'").fetchone()[0] == 14


async def test_reserve_commit_idempotency_and_expiry(authority, monkeypatch):
    harness, local = authority
    reserve = {"kind": "async_request_result", "producer": "worker", "session_id": "s", "ttl": 29, "idempotency_key": "request"}
    first, retry = await asyncio.gather(*(harness.call("artifact_reserve", reserve) for _ in range(2)))
    assert first == retry
    aid = first["id"]
    assert aid.startswith("art_") and len(aid) == 16
    assert (await harness.call("artifact_reserve", {**reserve, "ttl": 30}))["error"]["code"] == "conflict"
    assert (await harness.call("artifact_reserve", {**reserve, "ttl": 0}))["error"]["code"] == "invalid"
    conn = local._connect()
    row = conn.execute("SELECT * FROM artifact_reservations WHERE artifact_id = ?", (aid,)).fetchone()
    assert row["expires_at"] - row["created_at"] == pytest.approx(29)
    assert (await harness.call("artifact_metadata", {"id": aid}))["error"]["code"] == "not_found"
    assert (await harness.call("artifact_create", {"id": aid, "kind": "log", "title": "x", "content": "x"}))["error"]["code"] == "conflict"
    monkeypatch.setenv("KHONLIANG_STORE_IMPORT_SECRET", _SECRET)
    attempt = await harness.call("artifact_import", signed([import_row(aid, "x")]))
    assert attempt["rows"][0]["error"]["code"] == "conflict"
    unrelated = await harness.call("artifact_create", {"kind": "log", "title": "x", "content": "x"})
    commit_conflict = await harness.call("artifact_commit", {"id": unrelated["id"], "content": "different"})
    assert commit_conflict["error"]["code"] == "conflict"
    publish = {"id": aid, "content": "é\r\n", "title": "Result", "metadata": {"a": 1}}
    published = await harness.call("artifact_commit", publish)
    assert published == {"id": aid, "sha256": hashlib.sha256(b"\xc3\xa9\r\n").hexdigest(), "size": 4}
    assert await harness.call("artifact_commit", publish) == published
    assert (await harness.call("artifact_commit", {**publish, "content": "oops"}))["error"]["code"] == "conflict"
    assert await harness.call("artifact_reserve", reserve) == first
    assert conn.execute("SELECT COUNT(*) FROM artifact_reservations").fetchone()[0] == 0
    meta = await harness.call("artifact_metadata", {"id": aid})
    assert (meta["title"], meta["producer"], meta["session_id"], meta["metadata"], meta["ttl"]) == ("Result", "worker", "s", {"a": 1}, None)
    old = (await harness.call("artifact_reserve", {**reserve, "idempotency_key": "expired"}))["id"]
    with conn:
        conn.execute("UPDATE artifact_reservations SET expires_at = 0 WHERE artifact_id = ?", (old,))
    failed = await harness.call("artifact_commit", {"id": old, "content": "too late"})
    assert failed["error"]["code"] == "not_found"
    assert conn.execute("SELECT COUNT(*) FROM artifact_reservations").fetchone()[0] == 1


async def test_create_idempotency_scopes_producers_and_survives_payload_retirement(authority):
    harness, local = authority
    fallback = LocalArtifactStore(":memory:")
    harness.agent.set_backend(CompositeArtifactBackend(local=local, fallback=fallback))
    args = {"kind": "log", "title": "Log", "content": "original", "producer": "a", "idempotency_key": "key", "metadata": {"a": 1, "b": 2}}
    one = await harness.call("artifact_create", args)
    assert (await harness.call("artifact_create", {**args, "metadata": {"b": 2, "a": 1}})) == one
    assert (await harness.call("artifact_create", {**args, "content": "different"}))["error"]["code"] == "conflict"
    assert (await harness.call("artifact_create", {**args, "idempotency_key": "x" * 129}))["error"]["code"] == "invalid"
    other = await harness.call("artifact_create", {**args, "producer": "b"})
    assert other["id"] != one["id"]
    with local._connect() as conn:
        conn.execute("DELETE FROM artifacts WHERE id = ?", (one["id"],))
        conn.execute("INSERT INTO store_events(at, artifact_id, action, reason, actor, details_json) VALUES (0, ?, 'delete_artifact', 'expired', 'store', '{}')", (one["id"],))
    assert (await harness.call("artifact_create", args)) == one
    assert (await harness.call("artifact_create", {**args, "id": one["id"], "idempotency_key": "fresh"}))["error"]["code"] == "conflict"


async def test_hold_release_and_listing(authority):
    harness, local = authority
    artifact = await harness.call("artifact_create", {"kind": "log", "title": "Log", "content": "body"})
    aid = artifact["id"]
    ref = {"id": aid}
    assert await harness.call("artifact_holds", ref) == {**ref, "holds": []}
    hold = {**ref, "holder": "reviewer:review-1", "reason": "saved review"}
    first = await harness.call("artifact_hold", hold)
    assert await harness.call("artifact_hold", hold) == first
    await harness.call("artifact_hold", {**ref, "holder": "librarian:ref", "reason": "promotion"})
    result = await harness.call("artifact_holds", ref)
    assert [(r["holder"], r["reason"]) for r in result["holds"]] == [("librarian:ref", "promotion"), ("reviewer:review-1", "saved review")]
    conn = local._connect()
    with pytest.raises(sqlite3.IntegrityError, match="artifact is held"), conn:
        conn.execute("DELETE FROM artifacts WHERE id = ?", (aid,))
    released = await harness.call("artifact_release", {**ref, "holder": hold["holder"]})
    assert released["holds"] == result["holds"][:1]
    assert await harness.call("artifact_release", {**ref, "holder": hold["holder"]}) == released
    assert (await harness.call("artifact_hold", {**hold, "id": "art_missing"}))["error"]["code"] == "not_found"
    await harness.call("artifact_release", {**ref, "holder": "librarian:ref"})
    with conn:
        assert conn.execute("DELETE FROM artifacts WHERE id = ?", (aid,)).rowcount == 1


@pytest.mark.parametrize("operation", ["create", "commit"])
async def test_atomic_hold_and_idempotent_replay(authority, operation):
    harness, local = authority
    hold = {"holder": "reviewer:result", "reason": "saved output"}
    if operation == "create":
        inputs = {"kind": "log", "title": "out", "content": "body", "idempotency_key": "create-held"}
    else:
        reserved = await harness.call("artifact_reserve", {"kind": "log", "producer": "p", "session_id": "s"})
        inputs = {**reserved, "content": "body"}

    skill = f"artifact_{operation}"
    for invalid in ({}, {"holder": "r", "reason": False}, {"holder": " ", "reason": "x"}):
        assert (await harness.call(skill, {**inputs, "hold": invalid}))["error"]["code"] == "invalid"

    conn = local._connect()
    with conn:
        conn.execute(
            """CREATE TRIGGER reject_test_hold BEFORE INSERT ON artifact_holds
               BEGIN SELECT RAISE(ABORT, 'test holds unavailable'); END"""
        )
    assert (await harness.call(skill, {**inputs, "hold": hold}))["error"]["code"] == "unavailable"
    assert conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM artifact_idempotency").fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM artifact_reservations").fetchone()[0] == int(operation == "commit")
    with conn:
        conn.execute("DROP TRIGGER reject_test_hold")

    first = await harness.call(skill, {**inputs, "hold": hold})
    aid = first["id"]
    stored = await harness.call("artifact_holds", {"id": aid})
    assert len(stored["holds"]) == 1
    assert {key: stored["holds"][0][key] for key in hold} == hold
    assert await harness.call(skill, {**inputs, "hold": dict(reversed(tuple(hold.items())))}) == first
    assert await harness.call("artifact_holds", {"id": aid}) == stored
    assert (await harness.call(skill, {**inputs, "hold": {**hold, "reason": "different"}}))["error"]["code"] == "conflict"
    assert await harness.call("artifact_holds", {"id": aid}) == stored


@pytest.mark.parametrize("operation", ["create", "commit"])
async def test_atomic_leased_hold_is_renewed_by_identical_replay(authority, monkeypatch, operation):
    harness, _ = authority
    clock = [time.time()]
    monkeypatch.setattr("store.local_store.time", SimpleNamespace(time=lambda: clock[0]))
    hold = {"holder": "researcher:staging", "reason": "ingest in progress", "lease_seconds": 60}
    if operation == "create":
        inputs = {"kind": "log", "title": "out", "content": "body", "idempotency_key": "create-leased"}
    else:
        reserved = await harness.call("artifact_reserve", {"kind": "log", "producer": "p", "session_id": "s"})
        inputs = {**reserved, "content": "body"}
    skill = f"artifact_{operation}"
    for invalid in [0, -1, True, "60"]:
        result = await harness.call(skill, {**inputs, "hold": {**hold, "lease_seconds": invalid}})
        assert result["error"]["code"] == "invalid"
    first = await harness.call(skill, {**inputs, "hold": hold})
    ref = {"id": first["id"]}
    lease = (await harness.call("artifact_holds", ref))["holds"][0]
    assert lease["expires_at"] == clock[0] + 60
    clock[0] += 20
    assert await harness.call(skill, {**inputs, "hold": {**hold, "lease_seconds": 60.0}}) == first
    expected = {**lease, "expires_at": clock[0] + 60}
    assert (await harness.call("artifact_holds", ref))["holds"] == [expected]
    assert (await harness.call(skill, {**inputs, "hold": {**hold, "lease_seconds": 61}}))["error"]["code"] == "conflict"
    clock[0] = expected["expires_at"]
    assert (await harness.call("artifact_holds", ref))["holds"] == []


async def test_hold_renewal_never_shortens_a_lease_or_downgrades_a_permanent_hold(authority, monkeypatch):
    harness, local = authority
    clock = [time.time()]
    monkeypatch.setattr("store.local_store.time", SimpleNamespace(time=lambda: clock[0]))
    artifact = await harness.call("artifact_create", {"kind": "log", "title": "out", "content": "body"})
    hold = {"id": artifact["id"], "holder": "researcher:stage", "reason": "ingest"}
    leased = {**hold, "lease_seconds": 60}
    first = await harness.call("artifact_hold", leased)
    assert first["holds"][0]["expires_at"] == clock[0] + 60
    assert await harness.call("artifact_hold", leased) == first
    assert (await harness.call("artifact_hold", {**leased, "lease_seconds": float("inf")}))["error"]["code"] == "invalid"
    clock[0] += 30
    assert await harness.call("artifact_hold", {**leased, "lease_seconds": 10}) == first
    renewed = await harness.call("artifact_hold", leased)
    assert renewed["holds"][0]["expires_at"] == clock[0] + 60
    assert renewed["holds"][0]["created_at"] == first["holds"][0]["created_at"]
    permanent = await harness.call("artifact_hold", hold)
    assert "expires_at" not in permanent["holds"][0]
    assert await harness.call("artifact_hold", leased) == permanent
    conn = local._connect()
    with pytest.raises(sqlite3.IntegrityError, match="artifact is held"), conn:
        conn.execute("DELETE FROM artifacts WHERE id = ?", (artifact["id"],))
    with conn:
        # Set an elapsed lease directly to also exercise the trigger before
        # maintenance has removed the expired hold row.
        conn.execute("UPDATE artifact_holds SET expires_at = 0 WHERE artifact_id = ?", (artifact["id"],))
        assert conn.execute("DELETE FROM artifacts WHERE id = ?", (artifact["id"],)).rowcount == 1


async def test_only_successful_body_reads_update_usage(authority):
    harness, local = authority
    aid = (await harness.call("artifact_create", {"kind": "log", "title": "Log", "content": "line a\nline b"}))["id"]
    ref = {"id": aid}
    await harness.call("artifact_list", {})
    await harness.call("artifact_metadata", ref)
    conn = local._connect()
    sql = "SELECT access_count, last_access_at FROM artifacts WHERE id = ?"
    assert tuple(conn.execute(sql, (aid,)).fetchone()) == (0, None)
    assert (await harness.call("artifact_grep", {**ref, "pattern": "("}))["error"]["code"] == "invalid"
    for skill, args in [
        ("get", {}), ("head", {}), ("tail", {}),
        ("excerpt", {"start_line": 1, "end_line": 1}), ("grep", {"pattern": "line"}),
    ]:
        assert "text" in await harness.call(f"artifact_{skill}", {**ref, **args})
    count, last = conn.execute(sql, (aid,)).fetchone()
    assert count == 5
    assert last > 0


async def test_distill_bus_golden_cache_ttl_and_imported_identity(authority, monkeypatch):
    harness, local = authority
    monkeypatch.setenv("KHONLIANG_STORE_IMPORT_SECRET", _SECRET)
    source = import_row("art_log", "line a\nline b\nline c", title="log", session_id="s", trace_id="t")
    golden = "mode: brief\npurpose: p\nsource_lines: 3\nsource_chars: 20\n\nline a\nline b\nline c"
    cache = import_row(
        "art_bus_digest", golden, kind="distillation", title="Distillation of log",
        producer="bus", session_id="s", trace_id="t", source_artifacts=[source["id"]],
        metadata={"mode": "brief", "purpose": "p", "source_kind": "log", "max_chars": 200, "distiller_version": "v1"},
    )
    await harness.call("artifact_import", signed([source, cache]))
    args = {"id": source["id"], "purpose": "p", "max_chars": 200, "cache_ttl_seconds": 60}
    hit = await harness.call("artifact_distill", args)
    assert hit["distilled_artifact"]["id"] == cache["id"]
    assert hit["distilled_artifact"]["ttl"] is None
    assert hit["digest"] == golden
    conn = local._connect()
    with conn:
        conn.execute("UPDATE artifacts SET ttl = '2000-01-01T00:00:00.000000Z' WHERE id = ?", (cache["id"],))
    miss = await harness.call("artifact_distill", args)
    assert miss["digest"] == golden
    assert miss["distilled_artifact"]["id"] != cache["id"]
    assert miss["distilled_artifact"]["ttl"].endswith("Z")
    assert miss["distilled_artifact"]["metadata"] == cache["metadata"]
    assert await harness.call("artifact_distill", {**args, "cache_ttl_seconds": 120}) == miss
    forced = await harness.call("artifact_distill", {**args, "cache": False})
    assert forced["distilled_artifact"]["id"] != miss["distilled_artifact"]["id"]
    assert (await harness.call("artifact_distill", {**args, "cache_ttl_seconds": 0}))["error"]["code"] == "invalid"
    assert (await harness.call("artifact_create", {"kind": "distillation", "title": "spoof", "content": "x"}))["error"]["code"] == "invalid"


async def test_distill_many_bus_golden_and_optional_cache(authority):
    harness, local = authority
    await local.create(artifact_id="art_a", kind="log", title="a", content="alpha alpha alpha")
    await local.create(artifact_id="art_b", kind="log", title="b", content="beta beta beta")
    args = {"ids": ["art_a", "art_b"], "purpose": "combined", "max_chars": 400}
    golden = (
        "# a (art_a)\nmode: brief\npurpose: combined source=art_a\nsource_lines: 1\nsource_chars: 17\n\nalpha alpha alpha\n\n"
        "# b (art_b)\nmode: brief\npurpose: combined source=art_b\nsource_lines: 1\nsource_chars: 14\n\nbeta beta beta"
    )
    first = await harness.call("artifact_distill_many", args)
    assert first["digest"] == golden
    assert first["distilled_artifact"]["metadata"] == {"purpose": "combined", "source_count": 2}
    assert first["distilled_artifact"]["ttl"] is None
    second = await harness.call("artifact_distill_many", args)
    assert first["distilled_artifact"]["id"] != second["distilled_artifact"]["id"]
    assert (await harness.call("artifact_distill_many", {**args, "max_chars": 33}))["digest"] == golden[:33]
    cached = await harness.call("artifact_distill_many", {**args, "cache_ttl_seconds": 60})
    assert await harness.call("artifact_distill_many", {**args, "cache_ttl_seconds": 120}) == cached
    assert (await harness.call("artifact_distill_many", {**args, "ids": ["art_a", "art_missing"]}))["error"]["code"] == "not_found"
    assert (await harness.call("artifact_distill_many", {**args, "ids": []}))["error"]["code"] == "invalid"


async def test_single_distill_bus_empty_and_nonblank_line_limit(authority):
    harness, local = authority
    await local.create(artifact_id="art_empty", kind="log", title="Empty", content=" \r\n\t\n")
    empty = await harness.call("artifact_distill", {"id": "art_empty", "mode": ""})
    assert empty["digest"] == "mode: brief\npurpose: artifact distillation\nsource_lines: 2\nsource_chars: 5\n\n(artifact is empty)"
    diff = "\n".join(f"+ changed line {i}" for i in range(100))
    await local.create(artifact_id="art_diff", kind="git_diff", title="large diff", content=diff)
    result = await harness.call("artifact_distill", {"id": "art_diff", "purpose": "summarize diff for coding session", "max_chars": 500})
    assert result["digest"] == (
        "mode: brief\npurpose: summarize diff for coding session\nsource_lines: 100\nsource_chars: 1789\n\n"
        + "\n".join(f"+ changed line {i}" for i in range(20))
    )
