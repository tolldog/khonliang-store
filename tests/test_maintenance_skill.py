"""Exercise maintenance against the migrated Store schema and agent wiring."""

import asyncio
import json
import time
from types import SimpleNamespace

import pytest
from khonliang_bus import BaseAgent
from khonliang_bus.testing import AgentTestHarness

from store.agent import StoreAgent
from store.composite import CompositeArtifactBackend


pytestmark = pytest.mark.asyncio


def make_store(tmp_path, *, enforce=False, interval=None, backend="local"):
    config = tmp_path / "config.yaml"
    config.write_text(
        f"artifacts:\n  backend: {backend}\n"
        f"lifecycle:\n  enforce: {str(enforce).lower()}\n"
        + (f"  schedule_seconds: {interval}\n" if interval is not None else "")
        + "  rules:\n    tool_result: {class: transient}\n",
        encoding="utf-8",
    )
    return AgentTestHarness(StoreAgent, config_path=str(config))


@pytest.mark.parametrize("enforce", [False, True])
async def test_maintenance_report_and_sweep_use_configured_policy(tmp_path, enforce):
    harness = make_store(tmp_path, enforce=enforce, backend="composite")
    agent = harness.agent
    try:
        assert isinstance(agent._backend, CompositeArtifactBackend)
        local = agent._backend.local
        args = {"kind": "tool_result", "title": "Out", "content": "body", "ttl": "2000-01-01T00:00:00Z"}
        expired_args = {**args, "idempotency_key": "recent-key"}
        expired = (await harness.call("artifact_create", expired_args))["id"]
        held = (await harness.call("artifact_create", {
            **args, "idempotency_key": "old-key", "hold": {"holder": "test:ref", "reason": "saved"},
        }))["id"]
        durable = (await harness.call("artifact_create", {**args, "kind": "unknown"}))["id"]
        pending = (await harness.call("artifact_reserve", {"kind": "tool_result", "producer": "p", "session_id": "s"}))["id"]
        conn = local._connect()
        with conn:
            conn.execute("UPDATE artifact_idempotency SET created_at = 0 WHERE artifact_id = ?", (held,))
            conn.execute("UPDATE artifact_reservations SET expires_at = 0 WHERE artifact_id = ?", (pending,))

        report = await harness.call("store_maintenance", {"dry_run": False})
        assert report["action"] == "report"
        assert report["dry_run"] is True and report["enforce"] is enforce
        assert report["deleted"] == 0
        assert report["holds_coverage"]["held_artifact_count"] == 1
        assert [(row["id"], row["action"]) for row in report["candidates"]] == [
            (pending, "expire_reservation"), (expired, "delete_artifact"), (held, "prune_idempotency_key"),
        ]
        assert {"reason"} <= report["candidates"][0].keys()
        assert conn.execute("SELECT COUNT(*) FROM store_events").fetchone()[0] == 0

        preview = await harness.call("store_maintenance", {"action": "sweep"})
        assert preview["dry_run"] is True and preview["candidates"] == report["candidates"]
        result = await harness.call("store_maintenance", {"action": "sweep", "dry_run": False})
        assert result["dry_run"] is not enforce
        assert result["candidates"] == report["candidates"]
        assert result["deleted"] == (3 if enforce else 0)
        assert (await harness.call("artifact_holds", {"id": held}))["holds"][0]["holder"] == "test:ref"
        assert {row["id"] for row in await local.list()} == (
            {held, durable} if enforce else {held, durable, expired}
        )
        assert [row[0] for row in conn.execute("SELECT artifact_id FROM artifact_idempotency WHERE artifact_id = ?", (expired,))] == [expired]
        assert [row[0] for row in conn.execute("SELECT action FROM store_events ORDER BY seq")] == (
            ["expire_reservation", "delete_artifact", "prune_idempotency_key"] if enforce else []
        )
        assert (await harness.call("artifact_create", expired_args))["id"] == expired
        assert (await harness.call("store_maintenance", {"action": "purge"}))["error"]["code"] == "invalid"
        assert (await harness.call("store_maintenance", {"dry_run": "false"}))["error"]["code"] == "invalid"
    finally:
        await agent.shutdown()


@pytest.mark.parametrize("enforce", [False, True])
async def test_schedule_runs_report_or_enforced_sweep(tmp_path, monkeypatch, enforce):
    harness = make_store(tmp_path, enforce=enforce, interval=0.001)
    agent = harness.agent
    completed = asyncio.Event()
    reports = []
    handle = agent.handle_store_maintenance

    async def observe(args):
        result = await handle(args)
        reports.append(result)
        completed.set()
        return result

    async def wait_for_maintenance(_):
        # Exercise startup/stop without opening a Bus connection.
        await asyncio.wait_for(completed.wait(), timeout=2)

    try:
        artifact = await harness.call("artifact_create", {
            "kind": "tool_result", "title": "Out", "content": "body", "ttl": "2000-01-01T00:00:00Z",
        })
        monkeypatch.setattr(agent, "handle_store_maintenance", observe)
        monkeypatch.setattr(BaseAgent, "start", wait_for_maintenance)
        await agent.start()
        assert agent._maintenance_task is None
        assert len(reports) == 1
        assert reports[0]["action"] == ("sweep" if enforce else "report")
        assert reports[0]["dry_run"] is not enforce
        assert reports[0]["deleted"] == int(enforce)
        assert reports[0]["candidates"][0]["id"] == artifact["id"]
    finally:
        await agent.shutdown()


async def test_schedule_defaults_off_and_read_only_store_cannot_maintain(tmp_path, monkeypatch):
    harness = make_store(tmp_path)
    async def no_maintenance(agent):
        assert agent._maintenance_task is None

    monkeypatch.setattr(BaseAgent, "start", no_maintenance)
    try:
        await harness.agent.start()
    finally:
        await harness.agent.shutdown()

    harness = make_store(tmp_path, backend="bus", interval=1)
    try:
        await harness.agent.start()
        assert (await harness.call("store_maintenance", {}))["error"]["code"] == "unavailable"
    finally:
        await harness.agent.shutdown()


async def test_sweep_expires_and_audits_leases_but_keeps_permanent_holds(tmp_path, monkeypatch):
    harness = make_store(tmp_path, enforce=True)
    clock = [time.time()]
    monkeypatch.setattr("store.local_store.time", SimpleNamespace(time=lambda: clock[0]))
    agent = harness.agent
    try:
        args = {"kind": "tool_result", "title": "Out", "content": "body", "ttl": "2000-01-01T00:00:00Z"}
        hold = {"holder": "researcher:staging", "reason": "in flight"}
        leased = {**hold, "lease_seconds": 30}
        expiring = (await harness.call("artifact_create", {**args, "hold": leased}))["id"]
        permanent = (await harness.call("artifact_create", {**args, "hold": hold}))["id"]
        await harness.call("artifact_hold", {
            **leased, "holder": "researcher:secondary", "id": permanent, "lease_seconds": 10,
        })
        sweep = {"action": "sweep", "dry_run": False}
        before = await harness.call("store_maintenance", sweep)
        assert before["candidates"] == []
        clock[0] += 30
        preview = await harness.call("store_maintenance", {"action": "sweep"})
        assert preview["deleted"] == 0
        assert [(row["id"], row["action"]) for row in preview["candidates"]] == [
            (permanent, "expire_hold"), (expiring, "expire_hold"), (expiring, "delete_artifact"),
        ]
        conn = agent._backend._connect()
        assert conn.execute("SELECT COUNT(*) FROM artifact_holds").fetchone()[0] == 3
        applied = await harness.call("store_maintenance", sweep)
        assert applied["candidates"] == preview["candidates"]
        assert applied["deleted"] == 3
        assert (await harness.call("artifact_metadata", {"id": expiring}))["error"]["code"] == "not_found"
        remaining = await harness.call("artifact_holds", {"id": permanent})
        assert [(entry["holder"], entry["reason"]) for entry in remaining["holds"]] == [(hold["holder"], hold["reason"])]
        assert conn.execute("SELECT count(*) FROM artifact_holds").fetchone()[0] == 1
        events = conn.execute(
            "SELECT artifact_id, reason, details_json FROM store_events WHERE action = 'expire_hold' ORDER BY seq"
        )
        assert [(aid, reason, json.loads(details)["holder"]) for aid, reason, details in events] == [
            (permanent, "expired_hold_lease", "researcher:secondary"),
            (expiring, "expired_hold_lease", hold["holder"]),
        ]
    finally:
        await agent.shutdown()
