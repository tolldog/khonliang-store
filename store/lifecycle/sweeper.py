"""Select and apply Store sweep actions on a single SQLite snapshot."""

from __future__ import annotations

import json
import math
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime

from .policy import LifecyclePolicy, RetentionRule


@dataclass
class SweepPlan:
    candidates: list[dict] = field(default_factory=list)
    holds: dict[str, int] = field(default_factory=dict)
    referenced_ids: set[str] = field(default_factory=set)
    invalid_ttls: list[str] = field(default_factory=list)
    idempotency_keys: list[str] = field(default_factory=list)
    invalid_created_at: list[str] = field(default_factory=list)
    invalid_source_artifacts: list[str] = field(default_factory=list)


def timestamp(value: object) -> float | None:
    """Read a timezone-aware ISO timestamp or a numeric Unix timestamp."""
    try:
        if type(value) in (int, float):
            result = float(value)
        elif isinstance(value, str):
            parsed = datetime.fromisoformat(value)
            # Do not let the host timezone reinterpret ambiguous legacy dates.
            if parsed.tzinfo is None:
                return None
            result = parsed.timestamp()
        else:
            return None
    except (ValueError, OverflowError, OSError):
        return None
    return result if math.isfinite(result) else None


def _expiry(rule: RetentionRule, created: float, ttl: float | None) -> tuple[float, str] | None:
    deadlines = []
    if ttl is not None:
        deadlines.append((ttl, "expired_ttl"))
    elif rule.ttl_seconds is not None:
        deadlines.append((created + rule.ttl_seconds, "expired_policy_ttl"))
    if rule.max_age_seconds is not None:
        deadlines.append((created + rule.max_age_seconds, "expired_max_age"))
    # At equal deadlines prefer the explicit TTL (then policy TTL) as the reason.
    return min(deadlines, key=lambda deadline: deadline[0], default=None)


def build_plan(conn: sqlite3.Connection, policy: LifecyclePolicy, now: float) -> SweepPlan:
    plan = SweepPlan()
    plan.holds = dict(conn.execute(
        """SELECT artifact_id, COUNT(*) FROM artifact_holds
           WHERE expires_at IS NULL OR expires_at > ? GROUP BY artifact_id""", (now,),
    ))
    for artifact_id, holder, expires_at in conn.execute(
        """SELECT artifact_id, holder, expires_at FROM artifact_holds
           WHERE expires_at <= ? ORDER BY expires_at, artifact_id, holder""", (now,),
    ):
        plan.candidates.append({
            "id": artifact_id, "kind": "artifact_hold", "holder": holder, "action": "expire_hold",
            "reason": "expired_hold_lease", "expires_at": expires_at, "size_bytes": 0,
        })
    for artifact_id, refs_json in conn.execute(
        "SELECT id, source_artifacts FROM artifacts WHERE source_artifacts <> '[]' ORDER BY id"
    ):
        try:
            refs = json.loads(refs_json)
        except (ValueError, TypeError, RecursionError):
            refs = None
        if not isinstance(refs, list) or any(not isinstance(ref, str) or not ref for ref in refs):
            plan.invalid_source_artifacts.append(artifact_id)
        else:
            plan.referenced_ids.update(refs)

    # Reservations expire independently of the eventual artifact's retention class.
    # An occupied ID is not retired by sweeping a stray reservation for it.
    if not plan.invalid_source_artifacts:
        for artifact_id, kind, expiry in conn.execute(
            """SELECT r.artifact_id, r.kind, r.expires_at
               FROM artifact_reservations r
               WHERE r.expires_at <= ?
                 AND NOT EXISTS (SELECT 1 FROM artifacts a WHERE a.id = r.artifact_id)
               ORDER BY r.expires_at, r.artifact_id""",
            (now,),
        ):
            if artifact_id not in plan.holds and artifact_id not in plan.referenced_ids:
                plan.candidates.append({
                    "id": artifact_id, "kind": kind, "action": "expire_reservation",
                    "reason": "expired_reservation", "expires_at": expiry, "size_bytes": 0,
                })

    transient: list[dict] = []
    cache: list[dict] = []
    for artifact_id, kind, stored_class, created_at, ttl, size in conn.execute(
        "SELECT id, kind, retention_class, created_at, ttl, size_bytes FROM artifacts ORDER BY id"
    ):
        created = timestamp(created_at)
        deadline = timestamp(ttl)
        if created is None:
            plan.invalid_created_at.append(artifact_id)
        if ttl is not None and deadline is None:
            plan.invalid_ttls.append(artifact_id)
        if (
            created is None or (ttl is not None and deadline is None)
            or plan.invalid_source_artifacts or artifact_id in plan.holds or artifact_id in plan.referenced_ids
        ):
            continue
        rule = policy.rule_for(kind, stored_class)
        if rule.retention_class == "durable":
            continue
        expiry = _expiry(rule, created, deadline)
        if expiry is None or expiry[0] > now:
            continue
        bucket = transient if rule.retention_class == "transient" else cache
        bucket.append({
            "id": artifact_id, "kind": kind, "action": "delete_artifact",
            "reason": expiry[1], "expires_at": expiry[0], "size_bytes": size,
        })
    for bucket in (transient, cache):
        # IDs already come from SQLite in order; stable sort breaks expiry ties.
        bucket.sort(key=lambda candidate: candidate["expires_at"])
        plan.candidates.extend(bucket)

    # Older lifecycle schemas have no idempotency records.
    if conn.execute(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'artifact_idempotency'"
    ).fetchone():
        ttl_seconds = policy.idempotency_ttl_seconds
        for key, artifact_id, created_at in conn.execute(
            """SELECT key, artifact_id, created_at FROM artifact_idempotency
               WHERE created_at <= ? ORDER BY created_at, artifact_id, key""",
            (now - ttl_seconds,),
        ):
            created = timestamp(created_at)
            if created is None:
                continue
            plan.idempotency_keys.append(key)
            plan.candidates.append({
                "id": artifact_id, "kind": "idempotency_key", "action": "prune_idempotency_key",
                "reason": "expired_idempotency_key", "expires_at": created + ttl_seconds, "size_bytes": 0,
            })
    return plan


def apply_plan(conn: sqlite3.Connection, plan: SweepPlan, now: float) -> None:
    """Apply the plan from inside the same BEGIN IMMEDIATE transaction."""
    keys = iter(plan.idempotency_keys)
    for candidate in plan.candidates:
        action = candidate["action"]
        if action == "expire_hold":
            changed = conn.execute(
                "DELETE FROM artifact_holds WHERE artifact_id = ? AND holder = ?",
                (candidate["id"], candidate["holder"]),
            )
        elif action == "expire_reservation":
            changed = conn.execute("DELETE FROM artifact_reservations WHERE artifact_id = ?", (candidate["id"],))
        elif action == "prune_idempotency_key":
            changed = conn.execute("DELETE FROM artifact_idempotency WHERE key = ?", (next(keys),))
        else:
            changed = conn.execute("DELETE FROM artifacts WHERE id = ?", (candidate["id"],))
        if changed.rowcount != 1:
            raise sqlite3.IntegrityError("sweep candidate disappeared before deletion")
        details = {key: candidate[key] for key in ("kind", "expires_at", "size_bytes")}
        if action == "expire_hold":
            details["holder"] = candidate["holder"]
        conn.execute(
            """INSERT INTO store_events (at, artifact_id, action, reason, actor, details_json)
               VALUES (?, ?, ?, ?, 'store-primary', ?)""",
            (
                now, candidate["id"], candidate["action"], candidate["reason"],
                json.dumps(details),
            ),
        )
