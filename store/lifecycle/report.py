"""Report logical storage, protection, and advisory maintenance signals."""

from __future__ import annotations

import sqlite3
from bisect import bisect_right

from .policy import LifecyclePolicy
from .sweeper import SweepPlan, timestamp

_DAY = 86_400
_AGE_BOUNDARIES = (_DAY, 7 * _DAY, 30 * _DAY)
_AGE_LABELS = ("under_1d", "1d_to_7d", "7d_to_30d", "30d_and_older", "unknown")
_COLD_AGE_SECONDS = 30 * _DAY
_COLD_MAX_ACCESSES = 1


def build_report(conn: sqlite3.Connection, policy: LifecyclePolicy, now: float, plan: SweepPlan) -> dict:
    by_kind: dict[str, dict] = {}
    age_histogram = dict.fromkeys(_AGE_LABELS, 0)
    holds_coverage = {"artifact_count": 0, "held_artifact_count": 0, "held_bytes": 0, "hold_count": 0}
    reclaimed_ids = {candidate["id"] for candidate in plan.candidates if candidate["action"] == "delete_artifact"}
    invalid_ttls = set(plan.invalid_ttls)
    cold = []
    for artifact_id, kind, size, created_raw, access_count, last_raw, stored_class in conn.execute(
        """SELECT id, kind, size_bytes, created_at, access_count, last_access_at, retention_class
           FROM artifacts ORDER BY kind, id"""
    ):
        if kind not in by_kind:
            by_kind[kind] = {"count": 0, "bytes": 0, "held_count": 0, "held_bytes": 0, "would_reclaim_bytes": 0}
        stats = by_kind[kind]
        stats["count"] += 1
        stats["bytes"] += size
        holds_coverage["artifact_count"] += 1
        hold_count = plan.holds.get(artifact_id, 0)
        if hold_count:
            stats["held_count"] += 1
            stats["held_bytes"] += size
            holds_coverage["held_artifact_count"] += 1
            holds_coverage["held_bytes"] += size
            holds_coverage["hold_count"] += hold_count
        created = timestamp(created_raw)
        age_label = "unknown" if created is None else _AGE_LABELS[bisect_right(_AGE_BOUNDARIES, now - created)]
        age_histogram[age_label] += 1
        if artifact_id in reclaimed_ids:
            stats["would_reclaim_bytes"] += size
        elif (
            created is not None and 0 <= access_count <= _COLD_MAX_ACCESSES
            and not hold_count and not plan.invalid_source_artifacts
            and artifact_id not in plan.referenced_ids and artifact_id not in invalid_ttls
            and policy.rule_for(kind, stored_class).retention_class == "cache"
        ):
            last_access = timestamp(last_raw)
            if last_raw is not None and last_access is None:
                continue
            recency = max(created, last_access) if last_access is not None else created
            if now - recency >= _COLD_AGE_SECONDS:
                cold.append({
                    "id": artifact_id, "kind": kind, "size_bytes": size,
                    "last_activity_at": recency, "access_count": access_count,
                    "reason": "infrequent_and_inactive_cache",
                })
    cold.sort(key=lambda row: (row["last_activity_at"], row["access_count"], row["id"]))

    # A checksum match is a hint, not proof that bytes can safely be shared.
    dedup = [
        {"sha256": sha256, "count": count, "duplicate_count": count - 1,
         "potential_savings_bytes": total - largest if smallest == largest else 0}
        for sha256, count, total, smallest, largest in conn.execute(
            """SELECT sha256, COUNT(*), SUM(size_bytes), MIN(size_bytes), MAX(size_bytes)
               FROM artifacts GROUP BY sha256 HAVING COUNT(*) > 1 ORDER BY sha256"""
        )
    ]
    recommendations = []
    if plan.invalid_source_artifacts:
        recommendations.append({"action": "reconcile_lineage", "reason": "invalid_source_artifacts"})
    if plan.invalid_ttls or plan.invalid_created_at:
        recommendations.append({"action": "review_timestamps", "reason": "invalid_artifact_timestamps"})
    if plan.candidates:
        recommendations.append({"action": "review_sweep", "reason": "expired_sweep_candidates"})
    if dedup:
        recommendations.append({"action": "verify_dedup", "reason": "duplicate_sha256"})
    if cold:
        recommendations.append({"action": "review_cold_cache", "reason": "infrequent_and_inactive_cache"})
    return {
        "by_kind": by_kind,
        "age_histogram": age_histogram,
        "holds_coverage": holds_coverage,
        "dedup_opportunities": dedup,
        "cold_cache_candidates": cold,
        "recommended_actions": recommendations,
        "expired_idempotency_key_count": len(plan.idempotency_keys),
    }
