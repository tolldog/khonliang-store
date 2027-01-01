import json
import sqlite3
from datetime import datetime, timezone

import pytest

from store.lifecycle import parse_policy, run_maintenance

_DAY = 86_400
_NOW = 1_800_000_000
_SCHEMA = """
CREATE TABLE artifacts (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    producer TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    trace_id TEXT NOT NULL DEFAULT '',
    content_type TEXT NOT NULL DEFAULT 'text/plain',
    size_bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    metadata TEXT NOT NULL DEFAULT '{}',
    source_artifacts TEXT NOT NULL DEFAULT '[]',
    content TEXT NOT NULL DEFAULT '',
    ttl TEXT,
    created_at TEXT NOT NULL,
    last_access_at REAL,
    access_count INTEGER NOT NULL DEFAULT 0,
    retention_class TEXT
);
CREATE TABLE artifact_holds (
    artifact_id TEXT, holder TEXT, reason TEXT, created_at REAL, expires_at REAL,
    PRIMARY KEY (artifact_id, holder)
);
CREATE TABLE artifact_reservations (
    artifact_id TEXT PRIMARY KEY, kind TEXT, producer TEXT, session_id TEXT, expires_at REAL, created_at REAL
);
CREATE TABLE store_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL, artifact_id TEXT, action TEXT,
    reason TEXT, actor TEXT, details_json TEXT
);
CREATE TABLE artifact_idempotency (
    key TEXT PRIMARY KEY, producer TEXT, artifact_id TEXT, request_sha256 TEXT, created_at REAL
);
"""


def _iso(at):
    return datetime.fromtimestamp(at, timezone.utc).isoformat().replace("+00:00", "Z")


def _artifact(conn, id_, kind, *, age=2 * _DAY, size=10, sha=None, ttl=None,
              refs="[]", stored_class=None, access_count=0, last_access=None):
    conn.execute(
        """INSERT INTO artifacts (id, kind, created_at, ttl, size_bytes, sha256, source_artifacts,
                                  retention_class, access_count, last_access_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (id_, kind, _iso(_NOW - age), ttl, size, sha if sha is not None else id_, refs,
         stored_class, access_count, last_access),
    )


def _reservation(conn, id_, expires_at):
    conn.execute(
        "INSERT INTO artifact_reservations VALUES (?, 'review', 'test', 'session', ?, ?)",
        (id_, expires_at, _NOW - 60),
    )


def _hold(conn, id_, holder="reviewer"):
    conn.execute(
        "INSERT INTO artifact_holds(artifact_id, holder, reason, created_at) VALUES (?, ?, 'saved', ?)",
        (id_, holder, _NOW - 60),
    )


def _policy(*, enforce=False):
    return parse_policy({"enforce": enforce, "rules": {
        "transient": {"class": "transient", "ttl_seconds": _DAY, "max_age_seconds": 3 * _DAY},
        "cache": {"class": "cache", "max_age_seconds": 90 * _DAY},
        "review": {"class": "durable"},
    }})


@pytest.fixture
def conn():
    with sqlite3.connect(":memory:") as db:
        db.row_factory = sqlite3.Row
        db.executescript(_SCHEMA)
        yield db
    db.close()


def test_dry_run_plans_expiry_order_and_respects_holds_durable_and_live_references(conn):
    _reservation(conn, "r-a", _NOW)
    _reservation(conn, "r-b", _NOW - 1)
    _reservation(conn, "r-held", _NOW - 1)
    _reservation(conn, "r-source", _NOW)
    _reservation(conn, "r-live", _NOW + 1)
    _hold(conn, "r-held")
    _artifact(conn, "review", "review", ttl=_iso(_NOW - 1), refs='["source", "r-source"]')
    _artifact(conn, "source", "transient")
    _artifact(conn, "stored-durable", "transient", stored_class="durable")
    _artifact(conn, "unspecified", "unrecognized", ttl=_iso(_NOW - 30), stored_class="transient")
    _artifact(conn, "held", "transient")
    _hold(conn, "held")
    _artifact(conn, "c-old", "cache", ttl=_iso(_NOW - 30 * _DAY))
    _artifact(conn, "t-b", "transient")
    _artifact(conn, "t-a", "transient")
    _artifact(conn, "t-max", "transient", age=5 * _DAY, ttl=_iso(_NOW + 10))
    _artifact(conn, "t-ttl", "transient", ttl="2027-01-15T09:00:00+01:00")  # equal to _NOW
    _artifact(conn, "t-live", "transient", ttl=_iso(_NOW + 10))
    conn.commit()
    changes = conn.total_changes

    dry = run_maintenance(conn, _policy(enforce=True), _NOW, "sweep", True)
    report_only = run_maintenance(conn, _policy(), _NOW, "sweep", False)
    assert dry["dry_run"] is report_only["dry_run"] is True
    expected = [
        ("r-b", "expired_reservation"), ("r-a", "expired_reservation"),
        ("t-max", "expired_max_age"), ("t-a", "expired_policy_ttl"),
        ("t-b", "expired_policy_ttl"), ("t-ttl", "expired_ttl"), ("c-old", "expired_ttl"),
    ]
    assert [(row["id"], row["reason"]) for row in dry["candidates"]] == expected
    assert dry["candidates"] == report_only["candidates"]
    assert dry["deleted"] == dry["reclaimed_bytes"] == 0
    assert dry["would_reclaim_bytes"] == 50
    assert conn.total_changes == changes
    assert not conn.in_transaction
    assert conn.execute("SELECT COUNT(*) FROM store_events").fetchone()[0] == 0


def test_enforced_sweep_deletes_and_audits_actions_in_plan_order(conn):
    _reservation(conn, "expired-id", _NOW - 1)
    _artifact(conn, "transient-id", "transient", size=25)
    _artifact(conn, "durable-id", "review", ttl=_iso(_NOW - 1))
    conn.commit()
    policy = _policy(enforce=True)
    dry = run_maintenance(conn, policy, _NOW, "sweep", True)
    applied = run_maintenance(conn, policy, _NOW, "sweep", False)
    assert applied["dry_run"] is False
    assert applied["candidates"] == dry["candidates"]
    assert applied["deleted"] == 2 and applied["reclaimed_bytes"] == 25
    assert [row[0] for row in conn.execute("SELECT id FROM artifacts")] == ["durable-id"]
    assert conn.execute("SELECT COUNT(*) FROM artifact_reservations").fetchone()[0] == 0
    events = [tuple(row) for row in conn.execute(
        "SELECT at, artifact_id, action, reason, actor, details_json FROM store_events ORDER BY seq"
    )]
    assert [event[:5] for event in events] == [
        (_NOW, "expired-id", "expire_reservation", "expired_reservation", "store-primary"),
        (_NOW, "transient-id", "delete_artifact", "expired_policy_ttl", "store-primary"),
    ]
    assert json.loads(events[1][5]) == {
        "kind": "transient", "expires_at": _NOW - _DAY, "size_bytes": 25,
    }
    assert run_maintenance(conn, policy, _NOW, "sweep", False)["deleted"] == 0
    assert conn.execute("SELECT COUNT(*) FROM store_events").fetchone()[0] == 2


def test_audit_failure_rolls_back_entire_sweep(conn):
    _reservation(conn, "reservation", _NOW)
    _artifact(conn, "artifact", "transient")
    conn.executescript("""
        CREATE TRIGGER reject_delete_audit BEFORE INSERT ON store_events
        WHEN NEW.action = 'delete_artifact'
        BEGIN SELECT RAISE(ABORT, 'audit failure'); END;
    """)
    with pytest.raises(sqlite3.IntegrityError, match="audit failure"):
        run_maintenance(conn, _policy(enforce=True), _NOW, "sweep", False)
    assert not conn.in_transaction
    assert conn.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM artifact_reservations").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM store_events").fetchone()[0] == 0


def test_malformed_lineage_blocks_actions_and_invalid_ttls_are_reported(conn):
    _artifact(conn, "valid", "transient")
    _artifact(conn, "bad-ttl", "transient", age=10 * _DAY, ttl="Tuesday")
    _artifact(conn, "bad-lineage", "review", refs='{"source":"valid"}')
    _reservation(conn, "reservation", _NOW)
    conn.commit()
    policy = _policy(enforce=True)
    result = run_maintenance(conn, policy, _NOW, "report", False)
    assert result["dry_run"] is True
    assert result["invalid_source_artifacts"] == ["bad-lineage"]
    assert result["invalid_ttls"] == ["bad-ttl"]
    assert result["recommended_actions"] == [
        {"action": "reconcile_lineage", "reason": "invalid_source_artifacts"},
        {"action": "review_timestamps", "reason": "invalid_artifact_timestamps"},
    ]
    assert run_maintenance(conn, policy, _NOW, "sweep", False)["candidates"] == []
    conn.execute("UPDATE artifacts SET source_artifacts = '[]' WHERE id = 'bad-lineage'")
    conn.commit()
    result = run_maintenance(conn, policy, _NOW, "sweep", False)
    assert [row["id"] for row in result["candidates"]] == ["reservation", "valid"]
    assert conn.execute("SELECT ttl FROM artifacts WHERE id = 'bad-ttl'").fetchone()[0] == "Tuesday"


def test_report_counts_logical_bytes_holds_age_dedup_and_cold_recommendations(conn):
    _artifact(conn, "a", "transient", age=_DAY, size=40, sha="duplicate")
    _artifact(conn, "b", "transient", age=7 * _DAY, size=40, sha="duplicate")
    _hold(conn, "b")
    _hold(conn, "b", "librarian")
    _artifact(conn, "c", "review", age=0, size=2)
    _artifact(conn, "cold-few", "cache", age=30 * _DAY, access_count=1, last_access=_NOW - 30 * _DAY)
    _artifact(conn, "cold-zero", "cache", age=30 * _DAY, last_access=_NOW - 40 * _DAY)
    _artifact(conn, "recent", "cache", age=30 * _DAY, last_access=_NOW - 1)
    _artifact(conn, "frequent", "cache", age=30 * _DAY, access_count=2)
    _artifact(conn, "cache-expired", "cache", age=90 * _DAY)
    _artifact(conn, "invalid-date", "review", size=3)
    conn.execute("UPDATE artifacts SET created_at = 'unknown' WHERE id = 'invalid-date'")
    conn.commit()
    policy = _policy(enforce=True)
    changes = conn.total_changes

    report = run_maintenance(conn, policy, _NOW, "report", False)
    assert report["by_kind"] == {
        "cache": {"count": 5, "bytes": 50, "held_count": 0, "held_bytes": 0, "would_reclaim_bytes": 10},
        "review": {"count": 2, "bytes": 5, "held_count": 0, "held_bytes": 0, "would_reclaim_bytes": 0},
        "transient": {"count": 2, "bytes": 80, "held_count": 1, "held_bytes": 40, "would_reclaim_bytes": 40},
    }
    assert report["age_histogram"] == {
        "under_1d": 1, "1d_to_7d": 1, "7d_to_30d": 1, "30d_and_older": 5, "unknown": 1,
    }
    assert report["holds_coverage"] == {"artifact_count": 9, "held_artifact_count": 1, "held_bytes": 40, "hold_count": 2}
    assert report["dedup_opportunities"] == [
        {"sha256": "duplicate", "count": 2, "duplicate_count": 1, "potential_savings_bytes": 40},
    ]
    assert report["would_reclaim_bytes"] == 50
    assert [row["id"] for row in report["cold_cache_candidates"]] == ["cold-zero", "cold-few"]
    assert [row["action"] for row in report["recommended_actions"]] == [
        "review_timestamps", "review_sweep", "verify_dedup", "review_cold_cache",
    ]
    assert conn.total_changes == changes

    applied = run_maintenance(conn, policy, _NOW, "sweep", False)
    assert applied["candidates"] == report["candidates"]
    assert [row[0] for row in conn.execute("SELECT id FROM artifacts WHERE id LIKE 'cold-%' ORDER BY id")] == [
        "cold-few", "cold-zero",
    ]


def test_sweep_does_not_read_a_snapshot_until_it_can_lock_writers(tmp_path):
    path = tmp_path / "lifecycle.db"
    writer = sqlite3.connect(path)
    sweeper = sqlite3.connect(path, timeout=0)
    try:
        writer.executescript(_SCHEMA)
        _artifact(writer, "artifact", "transient")
        writer.commit()
        writer.execute("BEGIN IMMEDIATE")
        _hold(writer, "artifact")
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            run_maintenance(sweeper, _policy(enforce=True), _NOW, "sweep", False)
        writer.commit()
        result = run_maintenance(sweeper, _policy(enforce=True), _NOW, "sweep", False)
        assert result["candidates"] == []
    finally:
        writer.close()
        sweeper.close()


def test_invalid_arguments_and_caller_transaction_are_never_written(conn):
    policy = _policy(enforce=True)
    for now, action, dry_run in [(_NOW, "invalid", True), (_NOW, "sweep", 0), (float("nan"), "report", True)]:
        assert run_maintenance(conn, policy, now, action, dry_run)["error"]["code"] == "invalid"
    _artifact(conn, "pending", "transient")
    assert run_maintenance(conn, policy, _NOW, "sweep", False)["error"]["code"] == "unavailable"
    assert run_maintenance(conn, policy, _NOW, "sweep", True)["candidates"][0]["id"] == "pending"
    assert conn.in_transaction
    conn.rollback()


def test_idempotency_keys_are_retained_independently_and_pruned_after_the_policy_window(conn):
    _artifact(conn, "expired-payload", "transient")
    conn.executemany(
        "INSERT INTO artifact_idempotency VALUES (?, 'tester', ?, 'request-hash', ?)",
        [
            ("new-secret", "expired-payload", _NOW - _DAY + 1),
            ("boundary-secret", "expired-payload", _NOW - _DAY),
            ("older-secret", "absent-payload", _NOW - 2 * _DAY),
        ],
    )
    conn.commit()
    policy = _policy(enforce=True)
    changes = conn.total_changes
    report = run_maintenance(conn, policy, _NOW, "report", False)
    assert report["expired_idempotency_key_count"] == 2
    assert report["would_reclaim_bytes"] == 10
    assert "secret" not in str(report)
    assert conn.total_changes == changes

    result = run_maintenance(conn, policy, _NOW, "sweep", False)
    assert result["candidates"] == report["candidates"]
    assert [(row["id"], row["action"]) for row in result["candidates"]] == [
        ("expired-payload", "delete_artifact"),
        ("absent-payload", "prune_idempotency_key"),
        ("expired-payload", "prune_idempotency_key"),
    ]
    assert [row[0] for row in conn.execute("SELECT key FROM artifact_idempotency")] == ["new-secret"]
    assert [row[0] for row in conn.execute("SELECT action FROM store_events ORDER BY seq")] == [
        "delete_artifact", "prune_idempotency_key", "prune_idempotency_key",
    ]
    assert all("secret" not in row[0] for row in conn.execute("SELECT details_json FROM store_events"))

    extended = parse_policy({"enforce": True, "idempotency_ttl_seconds": 2 * _DAY})
    assert run_maintenance(conn, extended, _NOW + 2, "sweep", False)["candidates"] == []
    assert run_maintenance(conn, policy, _NOW + 2, "sweep", False)["deleted"] == 1


def test_base_lifecycle_schema_without_idempotency_records_still_reports(conn):
    conn.execute("DROP TABLE artifact_idempotency")
    report = run_maintenance(conn, _policy(), _NOW, "report", False)
    assert report["candidates"] == []
    assert report["expired_idempotency_key_count"] == 0
