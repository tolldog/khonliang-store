"""Store-owned artifact lifecycle maintenance."""

from __future__ import annotations

import sqlite3

from .policy import LifecyclePolicy, parse_policy
from .report import build_report
from .sweeper import apply_plan, build_plan, timestamp

__all__ = ["LifecyclePolicy", "parse_policy", "run_maintenance"]


def run_maintenance(
    conn: sqlite3.Connection, policy: LifecyclePolicy, now: float,
    action: str = "report", dry_run: bool = True,
) -> dict:
    """Plan maintenance, or atomically apply an explicitly enforced sweep.

    The caller must serialize use of the connection. An enforced sweep needs
    an idle connection so it can lock out competing writers before reading
    holds and lineage. Reports can also read a caller's existing snapshot.
    Byte counts describe logical payload size, not shrinkage of the DB file.
    """
    if action not in ("report", "sweep"):
        return {"error": {"code": "invalid", "message": "action must be report or sweep"}}
    if type(dry_run) is not bool:
        return {"error": {"code": "invalid", "message": "dry_run must be a boolean"}}
    at = timestamp(now)
    if at is None:
        return {"error": {"code": "invalid", "message": "now must be a finite timestamp"}}
    preview = action == "report" or dry_run or not policy.enforce
    if not preview and conn.in_transaction:
        return {"error": {"code": "unavailable", "message": "an enforced sweep needs an idle connection"}}
    owns_transaction = not conn.in_transaction
    if owns_transaction:
        conn.execute("BEGIN" if preview else "BEGIN IMMEDIATE")
    try:
        plan = build_plan(conn, policy, at)
        would_reclaim = sum(candidate["size_bytes"] for candidate in plan.candidates)
        result = {
            "action": action,
            "enforce": policy.enforce,
            "dry_run": preview,
            "candidates": plan.candidates,
            "would_reclaim_bytes": would_reclaim,
            "deleted": 0 if preview else len(plan.candidates),
            "reclaimed_bytes": 0 if preview else would_reclaim,
            "invalid_ttls": plan.invalid_ttls,
            "invalid_created_at": plan.invalid_created_at,
            "invalid_source_artifacts": plan.invalid_source_artifacts,
        }
        if action == "report":
            result.update(build_report(conn, policy, at, plan))
        if not preview:
            apply_plan(conn, plan, at)
        if owns_transaction:
            conn.execute("COMMIT")
        return result
    except BaseException:
        if owns_transaction and conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
