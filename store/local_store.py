"""Local SQLite-backed artifact store.

Owns the data: full schema lives in store's own SQLite file, no
shared-DB coupling with the bus. Implements every read method on
:class:`ArtifactBackend` plus the new ``create()`` write surface.

Phase 4a is the "writes work locally; reads from local-only" slice.
Phase 4b adds :class:`CompositeArtifactBackend` that unions
LocalArtifactStore with the bus-backed read fallback so the
existing bus-resident corpus remains visible while the new
write-path bakes in.

Response shapes mirror what :class:`BusBackedArtifactStore`
emits, so consumers (the viewer's prefetch path, the
``handle_artifact_*`` skill handlers) don't see a difference
when the backend swaps.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import math
import sqlite3
import threading
import time
import uuid

from collections.abc import Callable, Iterator
from contextlib import contextmanager
import regex
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Optional


logger = logging.getLogger(__name__)

from store.artifacts import MAX_LIST_LIMIT, ArtifactBackend, ListResult, artifact_error
from store.sensitivity import Sensitivity, artifact_is_private, private_source_sql
from store.distill import catalog as distill_catalog, runner as distill_runner
from store.distill.client import DistillConfig, DistillError
from store.docs import DocumentError
from store.docs.retrieve import DocumentResponseError
from store.lifecycle import LifecyclePolicy, run_maintenance
from store.schema import CREATED_AT_ORDER_KEY, migrate


# Match the bus's caps so artifacts written via the local skill
# can be migrated to / from the bus side without surprise size
# rejections at the boundary. ``MAX_LIST_LIMIT`` is defined in
# ``store.artifacts`` (its conceptual home is the bus REST clamp)
# and re-exported here so existing importers keep working.
DEFAULT_MAX_CHARS = 4000
HARD_MAX_CHARS = 20_000
MAX_ARTIFACT_BYTES = 10 * 1024 * 1024  # 10 MiB
MAX_GREP_MATCHES = 100
MAX_GREP_CONTEXT_LINES = 50
MAX_HEAD_TAIL_LINES = 1000
_RESERVATION_TTL_SECONDS = 3600
_DISTILLER_VERSION = "v1"
_DISTILLATION_KIND = "distillation"
# Preserve the historical producer so imported Bus cache records keep hitting.
_DISTILLATION_PRODUCER = "bus"
_TYPED_DISTILLATION_PRODUCER = "store-typed"
_MAX_CACHE_TTL_SECONDS = 365 * 24 * 3600
_TTL_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
_SQLITE_ISO_NOW = "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"

# ReDoS guard rail for ``grep``. The caller supplies the pattern, so a
# pathological regex (``(a+)+$``) over an adversarial line can wedge the
# ``asyncio.to_thread`` worker *uncancellably* under the stdlib ``re``
# engine — a single such line hangs forever. We match through the
# third-party ``regex`` module instead, which honours a ``timeout=``
# that genuinely raises ``TimeoutError`` mid-backtrack, and apply it
# per line. This keeps grep exactly line-oriented (each line is matched
# as its own string, identical to the old per-line ``re.search`` — no
# whole-body scan that could match across line breaks) while bounding
# any single line to ``GREP_MATCH_TIMEOUT_S``.
#
# Note on the aggregate: per-line timeout bounds each line, so total
# time is at most (line count) x ``GREP_MATCH_TIMEOUT_S``. Line count is
# itself bounded by ``MAX_ARTIFACT_BYTES`` (10 MiB), so the worst case
# is finite. We deliberately do NOT add a whole-scan wall-clock cap: a
# cap over the per-line loop would false-fail legitimate high-line-count
# artifacts (a 10 MiB body of short lines carries fixed per-call
# overhead that can exceed any fixed budget) without preventing a
# determined adversary from staying just under it. The infinite-hang
# fix — the actual reported bug — is fully delivered by the per-line
# timeout; a crafted multi-hundred-thousand-line artifact of
# catastrophic lines remains slow-but-finite, an accepted residual for
# an internal, trusted-producer artifact store.
MAX_GREP_PATTERN_LEN = 1000      # reject absurdly long patterns up front
GREP_MATCH_TIMEOUT_S = 1.0       # per-line backtracking budget


_SCHEMA = """
CREATE TABLE IF NOT EXISTS artifacts (
    id              TEXT PRIMARY KEY,
    kind            TEXT NOT NULL,
    title           TEXT NOT NULL,
    producer        TEXT NOT NULL DEFAULT '',
    session_id      TEXT NOT NULL DEFAULT '',
    trace_id        TEXT NOT NULL DEFAULT '',
    content_type    TEXT NOT NULL DEFAULT 'text/plain',
    size_bytes      INTEGER NOT NULL,
    sha256          TEXT NOT NULL,
    metadata        TEXT NOT NULL DEFAULT '{}',
    source_artifacts TEXT NOT NULL DEFAULT '[]',
    content         TEXT NOT NULL,
    ttl             TEXT,
    -- Sub-second precision so the canonical "newest first" ordering
    -- in list() resolves deterministically when two creates land in
    -- the same wall-second (a normal occurrence under test load and
    -- not unusual for an idle agent receiving a burst). The bus's
    -- schema uses second precision; we tighten here because the
    -- store-local DB is the new source of truth.
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_artifacts_session ON artifacts(session_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_kind ON artifacts(kind);
CREATE INDEX IF NOT EXISTS idx_artifacts_producer ON artifacts(producer);
"""

_METADATA_COLUMNS = """id, kind, title, producer, session_id, trace_id,
    content_type, size_bytes, sha256, metadata, source_artifacts, created_at, ttl, extra"""


class _AuthorityError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class _Artifact:
    id: str
    content: str | bytes
    size_bytes: int
    sha256: str
    kind: str
    title: str
    producer: str = ""
    session_id: str = ""
    trace_id: str = ""
    content_type: str = "text/plain"
    metadata: str = "{}"
    source_artifacts: str = "[]"
    extra: str = "{}"
    ttl: str | None = None
    created_at: str | None = None


@dataclass(frozen=True)
class _BoundedText:
    text: str
    truncated: bool
    start_line: Optional[int] = None
    end_line: Optional[int] = None


class LocalArtifactStore(ArtifactBackend):
    """SQLite-backed artifact store owned by the store agent.

    The connection is opened lazily on first use and closed via
    :meth:`close`. Writes are serialized through a per-instance
    threading lock — sqlite3 connections are not safe to share
    across threads under the default driver, and the store
    agent's HTTP viewer thread can race with the asyncio request
    handler unless we serialize.
    """

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        # ``check_same_thread=False`` lets the connection serve
        # both the asyncio loop and the viewer's HTTP thread; the
        # explicit lock below restores safety.
        self._conn: Optional[sqlite3.Connection] = None
        self._lock = threading.RLock()

    # -- lifecycle --------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        if self._conn is None:
            conn = sqlite3.connect(self._db_path, check_same_thread=False)
            try:
                conn.row_factory = sqlite3.Row
                conn.executescript(_SCHEMA)
                migrate(conn)
            except BaseException:
                conn.close()
                raise
            self._conn = conn
        return self._conn

    async def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def maintenance(
        self, policy: LifecyclePolicy, action: str, dry_run: bool,
    ) -> dict[str, Any]:
        return await self._run_authority(self._sync_maintenance, policy, action, dry_run)

    def _sync_maintenance(
        self, policy: LifecyclePolicy, action: str, dry_run: bool,
    ) -> dict[str, Any]:
        with self._lock:
            # The sweeper manages its own transaction and needs an idle connection.
            return run_maintenance(self._connect(), policy, time.time(), action, dry_run)

    # -- ArtifactBackend writes ------------------------------------------

    async def create(
        self,
        *,
        kind: str,
        title: str,
        content: str,
        producer: str = "",
        session_id: str = "",
        trace_id: str = "",
        content_type: str = "text/plain",
        metadata: Optional[dict[str, Any]] = None,
        source_artifacts: Optional[list[str]] = None,
        artifact_id: str = "",
        ttl: Optional[str] = None,
        idempotency_key: str | None = None,
        hold: dict[str, Any] | None = None,
        on_create: Callable[[sqlite3.Connection, dict[str, Any]], None] | None = None,
        idempotency_context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Insert a new artifact without modifying any existing binding."""
        if not kind or not title:
            return artifact_error("invalid", "kind is required" if not kind else "title is required")
        return await self._run_authority(
            self._sync_create, artifact_id, kind, title, content, producer,
            session_id, trace_id, content_type, metadata, source_artifacts, ttl, idempotency_key,
            hold, on_create, idempotency_context,
        )

    async def _run_authority(
        self, operation: Callable[..., dict[str, Any]], *args: Any,
    ) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(operation, *args)
        except (_AuthorityError, DistillError, DocumentError, DocumentResponseError) as exc:
            return artifact_error(exc.code, str(exc))
        except (ValueError, TypeError) as exc:
            return artifact_error("invalid", str(exc))
        except sqlite3.Error as exc:
            self._store_error_envelope(operation.__name__, exc)
            code = "capacity" if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL else "unavailable"
            return artifact_error(code, "local store error")

    @contextmanager
    def _write_transaction(self) -> Iterator[sqlite3.Connection]:
        # Serialize checks and writes even if a second Store process or
        # maintenance connection opens the DB.
        with self._lock:
            conn = self._connect()
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                yield conn

    def _sync_create(
        self, artifact_id: str, kind: str, title: str, content: str, producer: str,
        session_id: str, trace_id: str, content_type: str, metadata: dict[str, Any] | None,
        sources: list[str] | None, ttl: str | None, idempotency_key: str | None,
        hold: dict[str, Any] | None,
        on_create: Callable[[sqlite3.Connection, dict[str, Any]], None] | None = None,
        idempotency_context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        hold = self._normalize_hold(hold)
        size, sha = _content_digest(_utf8(content))
        metadata_json = _json_field(metadata if metadata is not None else {}, dict, "metadata")
        sources_json = _json_field(sources if sources is not None else [], list, "source_artifacts")
        artifact = _Artifact(
            artifact_id, content, size, sha, kind, title, producer, session_id,
            trace_id, content_type, metadata_json, sources_json, ttl=ttl,
        )
        key = _retry_key(producer, idempotency_key)
        digest = ""
        if key is not None:
            fields = _metadata_fields(artifact)
            if hold is not None:
                fields["hold"] = hold
            if idempotency_context is not None:
                fields["document"] = idempotency_context
            digest = _request_hash("create", fields)
        with self._write_transaction() as conn:
            if key is not None and (old := _retry_binding(conn, key, digest)) is not None:
                if on_create is not None:
                    # Publication's result belongs to this operation, not the
                    # current document head. Replaying must never run the hook.
                    saved = old["publication_result_json"]
                    if saved is None:
                        raise _AuthorityError("unavailable", "stored publication result is missing")
                    return json.loads(saved)
                existing = conn.execute(
                    f"SELECT {_METADATA_COLUMNS} FROM artifacts WHERE id = ?", (old["artifact_id"],),
                ).fetchone()
                if existing is not None:
                    if hold is not None:
                        self._put_hold(conn, old["artifact_id"], **hold)
                    return _row_to_dict(existing)
                if hold is not None:
                    raise _AuthorityError("not_found", "cannot attach a hold to a retired artifact")
                # Keys may outlive their payloads. Reconstruct the original
                # create response from this identical retry, not a new row.
                return _row_to_dict(_metadata_fields(replace(
                    artifact, id=old["artifact_id"], created_at=_iso_at(old["created_at"]),
                )))
            if artifact_id and _id_taken(conn, artifact_id):
                raise _AuthorityError("conflict", "duplicate artifact id")
            artifact = replace(artifact, id=artifact_id or _allocate_id(conn))
            if key is not None:
                now = time.time()
                artifact = replace(artifact, created_at=_iso_at(now))
                _remember_request(conn, key, producer, artifact.id, digest, now)
            result = _insert_artifact(conn, artifact)
            if hold is not None:
                self._put_hold(conn, artifact.id, **hold)
            if on_create is not None:
                on_create(conn, result)
                if key is not None:
                    conn.execute(
                        "UPDATE artifact_idempotency SET publication_result_json = ? WHERE key = ?",
                        (json.dumps(result, separators=(",", ":")), key),
                    )
            return result

    async def import_rows(
        self, rows: list[Any], *, dry_run: bool, nonce: str,
    ) -> dict[str, Any]:
        """Import a batch already authenticated by the Store skill."""
        return await self._run_authority(self._sync_import, rows, dry_run, nonce)

    def _sync_import(self, rows: list[Any], dry_run: bool, nonce: str) -> dict[str, Any]:
        results = []
        with self._write_transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM store_events WHERE action = 'import_request' AND reason = ?",
                (nonce,),
            ).fetchone():
                raise _AuthorityError("invalid", "operator import nonce already used")
            now = time.time()
            _event(conn, now, None, "import_request", nonce, "operator", {"dry_run": dry_run})
            # A dry run exercises decisions against earlier rows in this
            # batch without retaining any newly inserted artifact.
            preview: dict[str, _Artifact] = {}
            for item in rows:
                artifact_id = item.get("id") if isinstance(item, dict) else None
                if not isinstance(artifact_id, str):
                    artifact_id = ""
                else:
                    try:
                        artifact_id.encode("utf-8")
                    except UnicodeEncodeError:
                        artifact_id = ""
                try:
                    artifact = _import_artifact(item)
                    existing = conn.execute(
                        f"SELECT {_METADATA_COLUMNS}, content FROM artifacts WHERE id = ?",
                        (artifact.id,),
                    ).fetchone()
                    if existing is not None:
                        outcome = _compare_import(artifact, dict(existing))
                    elif artifact.id in preview:
                        outcome = _compare_import(artifact, vars(preview[artifact.id]))
                    elif _id_taken(conn, artifact.id):
                        raise _AuthorityError("conflict", "artifact id is reserved or retired")
                    else:
                        if dry_run:
                            preview[artifact.id] = artifact
                        else:
                            _insert_artifact(conn, artifact)
                            _verify_import(conn, artifact)
                        outcome = {"status": "imported"}
                except (ValueError, TypeError) as exc:
                    outcome = {
                        "status": "conflict",
                        **artifact_error(getattr(exc, "code", "invalid"), str(exc)),
                    }
                result = {"id": artifact_id, **outcome}
                _event(conn, now, artifact_id, "import", outcome["status"], "operator", {
                    "dry_run": dry_run,
                    **{key: value for key, value in outcome.items() if key != "status"},
                })
                results.append(result)
        return {"rows": results}

    async def reserve(
        self, kind: str, producer: str, session_id: str, ttl: int | None = None,
        *, idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return await self._run_authority(
            self._sync_reserve, kind, producer, session_id, ttl, idempotency_key,
        )

    def _sync_reserve(
        self, kind: str, producer: str, session_id: str, ttl: int | None,
        idempotency_key: str | None,
    ) -> dict[str, Any]:
        if not kind or kind == _DISTILLATION_KIND:
            raise ValueError("kind is required and must not be 'distillation'")
        seconds = _RESERVATION_TTL_SECONDS if ttl is None else ttl
        if not isinstance(seconds, int) or isinstance(seconds, bool) or not 0 < seconds <= _MAX_CACHE_TTL_SECONDS:
            raise ValueError("ttl must be a positive duration in seconds, at most 1 year")
        key = _retry_key(producer, idempotency_key)
        digest = _request_hash("reserve", [kind, producer, session_id, seconds]) if key is not None else ""
        with self._write_transaction() as conn:
            if key is not None and (old := _retry_binding(conn, key, digest)) is not None:
                return {"id": old["artifact_id"]}
            now = time.time()
            artifact_id = _allocate_id(conn)
            conn.execute(
                "INSERT INTO artifact_reservations VALUES (?, ?, ?, ?, ?, ?)",
                (artifact_id, kind, producer, session_id, now + seconds, now),
            )
            if key is not None:
                _remember_request(conn, key, producer, artifact_id, digest, now)
        return {"id": artifact_id}

    async def commit(
        self, artifact_id: str, content: str, *, title: str | None = None,
        metadata: dict[str, Any] | None = None,
        hold: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await self._run_authority(self._sync_commit, artifact_id, content, title, metadata, hold)

    def _sync_commit(
        self, artifact_id: str, content: str, title: str | None,
        metadata: dict[str, Any] | None, hold: dict[str, Any] | None,
    ) -> dict[str, Any]:
        hold = self._normalize_hold(hold)
        size, sha = _content_digest(_utf8(content))
        metadata_json = _json_field(metadata if metadata is not None else {}, dict, "metadata")
        result = {"id": artifact_id, "sha256": sha, "size": size}
        with self._write_transaction() as conn:
            reservation = conn.execute(
                "SELECT * FROM artifact_reservations WHERE artifact_id = ?", (artifact_id,),
            ).fetchone()
            if reservation is None:
                existing = conn.execute(
                    """SELECT title, metadata, sha256, size_bytes, content,
                           (SELECT details_json FROM store_events WHERE artifact_id = artifacts.id
                               AND action = 'commit_reservation') AS commit_details
                       FROM artifacts WHERE id = ?""",
                    (artifact_id,),
                ).fetchone()
                if existing is None:
                    raise _AuthorityError("not_found", "reservation not found")
                if existing["commit_details"] is None:
                    raise _AuthorityError("conflict", "artifact id is not bound to a reservation")
                if (
                    existing["sha256"] != sha or existing["size_bytes"] != size
                    or existing["content"] != content
                    or (title is not None and existing["title"] != title)
                    or (metadata is not None and existing["metadata"] != metadata_json)
                    or json.loads(existing["commit_details"]).get("hold") != hold
                ):
                    raise _AuthorityError("conflict", "artifact already committed with different content, metadata, or hold")
                if hold is not None:
                    self._put_hold(conn, artifact_id, **hold)
                return result
            now = time.time()
            if reservation["expires_at"] <= now:
                raise _AuthorityError("not_found", "reservation expired")
            _insert_artifact(conn, _Artifact(
                artifact_id, content, size, sha, reservation["kind"],
                reservation["kind"] if title is None else title, reservation["producer"],
                reservation["session_id"], metadata=metadata_json,
            ))
            if hold is not None:
                self._put_hold(conn, artifact_id, **hold)
            conn.execute("DELETE FROM artifact_reservations WHERE artifact_id = ?", (artifact_id,))
            _event(conn, now, artifact_id, "commit_reservation", "committed", reservation["producer"],
                   {"hold": hold} if hold is not None else {})
        return result

    async def hold(
        self, artifact_id: str, holder: str, reason: str, *, lease_seconds: float | None = None,
    ) -> dict[str, Any]:
        return await self._run_authority(self._sync_holds, artifact_id, holder, reason, lease_seconds)

    async def release(self, artifact_id: str, holder: str) -> dict[str, Any]:
        return await self._run_authority(self._sync_holds, artifact_id, holder, None)

    async def holds(self, artifact_id: str) -> dict[str, Any]:
        return await self._run_authority(self._sync_holds, artifact_id, None, None)

    def _sync_holds(self, artifact_id, holder, reason, lease_seconds=None) -> dict[str, Any]:
        if holder is None:
            with self._lock:
                return self._read_holds(self._connect(), artifact_id)
        with self._write_transaction() as conn:
            if reason is None:
                conn.execute(
                    "DELETE FROM artifact_holds WHERE artifact_id = ? AND holder = ?",
                    (artifact_id, holder),
                )
            else:
                if not _artifact_exists(conn, artifact_id):
                    raise _AuthorityError("not_found", "artifact not found")
                self._put_hold(conn, artifact_id, holder, reason, self._lease_seconds(lease_seconds))
            return self._read_holds(conn, artifact_id)

    @staticmethod
    def _put_hold(
        conn: sqlite3.Connection, artifact_id: str, holder: str, reason: str,
        lease_seconds: float | None = None,
    ) -> None:
        now = time.time()
        expires_at = None if lease_seconds is None else now + lease_seconds
        conn.execute(
            """INSERT INTO artifact_holds(artifact_id, holder, reason, created_at, expires_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(artifact_id, holder) DO UPDATE SET reason = excluded.reason,
                   expires_at = CASE
                       WHEN artifact_holds.expires_at IS NULL OR excluded.expires_at IS NULL THEN NULL
                       ELSE max(artifact_holds.expires_at, excluded.expires_at)
                   END""",
            (artifact_id, holder, reason, now, expires_at),
        )

    @staticmethod
    def _lease_seconds(value: Any) -> float | None:
        if value is None:
            return None
        if type(value) not in (int, float) or not 0 < value < math.inf:
            raise ValueError("lease_seconds must be a positive finite number")
        try:
            return float(value)
        except OverflowError as exc:
            raise ValueError("lease_seconds must be a positive finite number") from exc

    @classmethod
    def _normalize_hold(cls, hold: Any) -> dict[str, Any] | None:
        if hold is None:
            return None
        if (
            not isinstance(hold, dict) or hold.keys() - {"holder", "reason", "lease_seconds"}
            or any(not isinstance(hold.get(field), str) or not hold[field].strip() for field in ("holder", "reason"))
        ):
            raise ValueError("hold must contain nonempty string holder and reason")
        duration = cls._lease_seconds(hold.get("lease_seconds"))
        return (
            {"holder": hold["holder"], "reason": hold["reason"]} if duration is None
            else {**hold, "lease_seconds": duration}
        )

    @staticmethod
    def _read_holds(conn, artifact_id) -> dict[str, Any]:
        if not _artifact_exists(conn, artifact_id):
            raise _AuthorityError("not_found", "artifact not found")
        rows = conn.execute(
            """SELECT holder, reason, created_at, expires_at FROM artifact_holds
               WHERE artifact_id = ? AND (expires_at IS NULL OR expires_at > ?) ORDER BY holder""",
            (artifact_id, time.time()),
        )
        holds = []
        for row in rows:
            entry = dict(row)
            if entry["expires_at"] is None:
                del entry["expires_at"]
            holds.append(entry)
        return {"id": artifact_id, "holds": holds}

    async def distill(
        self, artifact_id: str, *, mode: str = "brief", purpose: str = "",
        max_chars: int = 4000, cache: bool = True, cache_ttl_seconds: int | None = None,
        allow_private: bool = True,
    ) -> dict[str, Any]:
        return await self._run_authority(
            self._sync_distill, [artifact_id], mode, purpose, max_chars, cache, cache_ttl_seconds, False, allow_private,
        )

    async def distill_many(
        self, ids: list[str], *, mode: str = "brief", purpose: str = "",
        max_chars: int = 8000, cache: bool | None = None, cache_ttl_seconds: int | None = None,
        allow_private: bool = True,
    ) -> dict[str, Any]:
        return await self._run_authority(
            self._sync_distill, ids, mode, purpose, max_chars,
            cache_ttl_seconds is not None if cache is None else cache, cache_ttl_seconds, True, allow_private,
        )

    def _sync_distill(self, ids, mode, purpose, max_chars, cache, cache_ttl_seconds, many, allow_private):
        if not ids:
            raise ValueError("ids is required")
        if cache_ttl_seconds is not None and (
            isinstance(cache_ttl_seconds, bool) or not isinstance(cache_ttl_seconds, int)
            or not 0 < cache_ttl_seconds <= _MAX_CACHE_TTL_SECONDS
        ):
            raise ValueError(f"cache_ttl_seconds must be a positive integer <= {_MAX_CACHE_TTL_SECONDS} (1 year)")
        ref = {"source_artifacts": ids} if many else {"source_artifact": ids[0]}
        sources_json = json.dumps(ids)
        with self._write_transaction() as conn:
            if not allow_private:
                policy = Sensitivity(conn)
                for aid in ids:
                    if policy.private(artifact_id=aid):
                        raise _AuthorityError("not_found", f"artifact not found: {aid}")
            if cache:
                for aid in ids:
                    if not _artifact_exists(conn, aid):
                        raise _AuthorityError("not_found", f"artifact not found: {aid}")
                cached = _find_distillation(conn, ids[0], sources_json, mode, purpose, max_chars, many)
                if cached is not None:
                    meta = _row_to_dict(cached)
                    digest = _as_text(meta.pop("content"))
                    _increment_access(conn, [meta["id"]])
                    return {**ref, "distilled_artifact": meta, "digest": digest}
            sections = []
            for aid in ids:
                source = conn.execute(
                    "SELECT title, kind, session_id, trace_id, content FROM artifacts WHERE id = ?", (aid,),
                ).fetchone()
                if source is None:
                    raise _AuthorityError("not_found", f"artifact not found: {aid}")
                digest = _distill_text(
                    _as_text(source["content"]), mode=mode,
                    purpose=f"{purpose} source={aid}" if many else purpose,
                    max_chars=max(500, max_chars // len(ids)) if many else max_chars,
                )
                if many:
                    sections.append(f"# {source['title']} ({aid})\n{digest}")
            if many:
                digest = _bound_text("\n\n".join(sections), max_chars, truncated=False).text
                title, session_id, trace_id = "Distillation of multiple artifacts", "", ""
                metadata = {"purpose": purpose, "source_count": len(ids)}
            else:
                title = f"Distillation of {source['title']}"
                session_id, trace_id = source["session_id"], source["trace_id"]
                metadata = {"purpose": purpose, "source_kind": source["kind"]}
            if not many or cache or cache_ttl_seconds is not None or mode != "brief":
                metadata.update(mode=mode, max_chars=max_chars, distiller_version=_DISTILLER_VERSION)
            ttl = None if cache_ttl_seconds is None else (
                datetime.now(timezone.utc) + timedelta(seconds=cache_ttl_seconds)
            ).strftime(_TTL_FORMAT)
            size, sha = _content_digest(digest.encode("utf-8"))
            meta = _insert_artifact(conn, _Artifact(
                _allocate_id(conn), digest, size, sha, _DISTILLATION_KIND, title,
                _DISTILLATION_PRODUCER, session_id, trace_id, metadata=json.dumps(metadata, sort_keys=True),
                source_artifacts=sources_json, ttl=ttl,
            ))
            _increment_access(conn, ids)
            return {**ref, "distilled_artifact": meta, "digest": digest}

    # -- Typed distill authority ------------------------------------------

    async def distill_typed(self, config: DistillConfig, args: dict[str, Any], *, queue="default",
                            allow_private: bool = True) -> dict[str, Any]:
        return await self._run_authority(distill_runner.run, self, config, args, queue, allow_private)

    async def distill_search(self, args: dict[str, Any], *, allow_private: bool = True) -> dict[str, Any]:
        return await self._run_authority(self._distill_read, distill_catalog.search, args, allow_private)

    async def distill_job_create(self, config: DistillConfig, args: dict[str, Any], *,
                                 allow_private: bool = True) -> dict[str, Any]:
        return await self._run_authority(distill_runner.create_job, self, config, args, allow_private)

    async def distill_job_status(self, job_id: str, *, allow_private: bool = True) -> dict[str, Any]:
        return await self._run_authority(self._distill_read, distill_catalog.job_status, job_id, allow_private)

    async def distill_job_next(self) -> dict[str, Any]:
        return await self._run_authority(self._distill_write, distill_catalog.next_item)

    async def distill_job_finish(self, item: dict[str, Any], result: dict[str, Any]) -> dict[str, Any]:
        return await self._run_authority(self._distill_write, distill_catalog.finish_item, item, result)

    def _distill_read(self, operation, *args):
        with self._lock:
            return operation(self._connect(), *args)

    def _distill_write(self, operation, *args):
        with self._write_transaction() as conn:
            return operation(conn, *args)

    def _reuse_typed_distill(self, entry, source, key, classification):
        result = json.loads(entry["content"])
        if entry["same_source"]:
            return _typed_distill_response(result, classification, cached=True)
        # A content match is safe to reuse, but never return a different document's
        # artifact ID, provenance, or search hit. Publish under this source binding.
        return self._save_typed_distill(source, key, result, classification, True, reused=True)

    def _save_typed_distill(self, source, key, result, classification, cache, *, reused=False):
        with self._write_transaction() as conn:
            if cache:
                entry = distill_catalog.cache_entry(conn, key, source)
                if entry is not None:
                    result = json.loads(entry["content"])
                    if entry["same_source"]:
                        return _typed_distill_response(result, classification, cached=True)
                    reused = True
            if ((source.artifact_id and not _artifact_exists(conn, source.artifact_id))
                    or (source.version_id and conn.execute(
                        "SELECT 1 FROM doc_versions WHERE version_id = ?", (source.version_id,),
                    ).fetchone() is None)):
                raise _AuthorityError("not_found", "distill source no longer exists")
            aid = _allocate_id(conn)
            payload = _typed_distill_response({**result, "artifact_id": aid}, classification, cached=False)
            metadata = {
                "profile": payload["profile"], "profile_version": payload["profile_version"], "model": payload["model"],
                "document_id": source.document_id, "version_id": source.version_id, "pages": list(source.pages),
                "source_key": source.source_key, "source_artifact_id": source.artifact_id, "project": source.project,
                "cache_key": key, "needs_review": source.needs_review,
            }
            content = distill_catalog.encode(payload)
            size, sha = _content_digest(content.encode("utf-8"))
            _insert_artifact(conn, _Artifact(
                aid, content, size, sha, _DISTILLATION_KIND, f"Distillation of {source.title}",
                _TYPED_DISTILLATION_PRODUCER, content_type="application/json",
                metadata=distill_catalog.encode(metadata), source_artifacts=distill_catalog.encode(source.artifacts),
            ))
            distill_catalog.index_record(conn, aid, source, payload["profile"], payload["record"])
            _increment_access(conn, source.artifacts)
        return {**payload, "cached": reused}

    # -- ArtifactBackend reads -------------------------------------------

    @staticmethod
    def _store_error_envelope(op: str, exc: sqlite3.Error) -> dict[str, Any]:
        """Log a SQLite failure without leaking details in the backend result."""
        logger.warning(
            "local store error during %s: %s: %s",
            op, type(exc).__name__, exc, exc_info=True,
        )
        return {"error": "local store error"}

    async def metadata(self, artifact_id: str) -> dict[str, Any]:
        try:
            result = await asyncio.to_thread(self._sync_metadata, artifact_id)
        except sqlite3.Error as exc:
            return self._store_error_envelope("metadata", exc)
        return result or {"error": "artifact not found"}

    def _sync_metadata(self, artifact_id: str) -> Optional[dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            row = conn.execute(
                f"SELECT {_METADATA_COLUMNS} FROM artifacts WHERE id = ?",
                (artifact_id,),
            ).fetchone()
        return _row_to_dict(row) if row else None

    async def list(
        self,
        *,
        session_id: str = "",
        kind: str = "",
        producer: str = "",
        limit: int = 20,
        metadata: Optional[dict[str, Any]] = None,
        since: Optional[float] = None,
        allow_private: bool = True,
    ) -> ListResult:
        try:
            return await asyncio.to_thread(
                self._sync_list, session_id, kind, producer, limit, metadata, since, allow_private
            )
        except sqlite3.Error as exc:
            return self._store_error_envelope("list", exc)
        except ValueError as exc:
            # An un-representable metadata key (e.g. one containing a
            # double quote) surfaces as a clean error envelope rather
            # than crashing the skill outside the sqlite3.Error guard.
            return {"error": str(exc)}
        except OverflowError:
            # A metadata integer larger than signed 64 bits can't be
            # bound into SQLite. The skill parser rejects these up
            # front, but a direct / composite caller can still reach
            # here — degrade to the same structured envelope rather
            # than letting OverflowError escape.
            return {"error": "metadata integer value out of range"}

    async def _filter_public_artifacts(self, items: list[dict[str, Any]]) -> dict[str, Any]:
        def read():
            with self._lock:
                policy = Sensitivity(self._connect())
                return {"artifacts": [item for item in items
                                      if isinstance(item, dict) and not artifact_is_private(item, policy)]}

        return await self._run_authority(read)

    def _sync_list(
        self, session_id: str, kind: str, producer: str, limit: int,
        metadata: Optional[dict[str, Any]] = None,
        since: Optional[float] = None,
        allow_private: bool = True,
    ) -> list[dict[str, Any]]:
        # Clamp to ``[0, MAX_LIST_LIMIT]`` rather than
        # ``[1, MAX_LIST_LIMIT]``: a caller asking for ``limit=0``
        # is asking "is anything matching?" without paying for
        # the rows, and the right answer is ``[]`` — silently
        # bumping to 1 (the previous behavior) returns content
        # they didn't want.
        clamped = max(0, min(int(limit), MAX_LIST_LIMIT))
        if clamped == 0:
            return []
        clauses, params = [], []
        if not allow_private:
            private = private_source_sql("'artifact'", "artifacts.id")
            clauses.append(f"NOT {private}")
        if session_id:
            clauses.append("session_id = ?")
            params.append(session_id)
        if kind:
            clauses.append("kind = ?")
            params.append(kind)
        if producer:
            clauses.append("producer = ?")
            params.append(producer)
        if metadata:
            # Subset/AND match pushed into SQLite: one
            # ``json_extract`` equality per filter pair. The JSON
            # path is a bound parameter (never string-interpolated
            # into SQL), and the key is double-quoted *within* that
            # path (``$."<key>"``) so it's always read as a single
            # literal object member — a key containing ``.``/``[]``
            # can't be reinterpreted as a nested-path traversal.
            # This keeps the local match flat and consistent with
            # the bus-side ``metadata_matches`` (literal-key) even
            # for direct backend callers that bypass the handler's
            # key-charset validation. ``limit`` then applies over
            # the *matched* set, not a pre-filter page.
            #
            # Booleans need ``json_type`` rather than a value
            # equality: ``json_extract`` coerces a JSON ``true`` to
            # the integer ``1`` (and ``false`` to ``0``), so a plain
            # ``= ?`` would conflate ``{"k": true}`` with ``{"k":
            # 1}``. Match the JSON type for bools, and for genuine
            # numbers exclude JSON booleans from the equality so a
            # ``0``/``1`` filter doesn't pick up ``false``/``true``.
            # Mirrors the bus-side ``_scalar_eq`` guard.
            for key, value in metadata.items():
                path = _json_member_path(key)
                if value is None:
                    # A ``None`` filter means "this member is JSON
                    # null". SQL ``json_extract(...) = NULL`` is never
                    # true (NULL compares unknown), so a naive ``= ?``
                    # would silently match nothing here while the
                    # bus-side ``metadata_matches`` matches a stored
                    # null — a backend divergence. Match the JSON type
                    # instead; a *missing* member yields ``json_type``
                    # NULL (not the string ``'null'``) and correctly
                    # does not match.
                    clauses.append("json_type(metadata, ?) = 'null'")
                    params.append(path)
                elif isinstance(value, bool):
                    clauses.append("json_type(metadata, ?) = ?")
                    params.append(path)
                    params.append("true" if value else "false")
                elif isinstance(value, (int, float)):
                    clauses.append(
                        "json_extract(metadata, ?) = ? "
                        "AND json_type(metadata, ?) NOT IN ('true', 'false')"
                    )
                    params.append(path)
                    params.append(value)
                    params.append(path)
                else:
                    clauses.append("json_extract(metadata, ?) = ?")
                    params.append(path)
                    params.append(value)
        if since is not None:
            clauses.append(f"({CREATED_AT_ORDER_KEY}) >= ?")
            params.append(_epoch_to_iso(since))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            conn = self._connect()
            # SQLite's ``rowid`` increments monotonically per
            # INSERT, so it's a stable insertion-order tie-breaker
            # when two rows share the same ``created_at`` (still
            # possible at millisecond precision under burst
            # writes). Random UUID-derived ``id`` doesn't
            # represent insertion order so it can't serve.
            rows = conn.execute(
                f"""
                SELECT {_METADATA_COLUMNS}
                FROM artifacts {where}
                ORDER BY ({CREATED_AT_ORDER_KEY}) DESC, rowid DESC
                LIMIT ?
                """,
                (*params, clamped),
            ).fetchall()
        return [_row_to_dict(r) for r in rows]

    async def get(
        self, artifact_id: str, *, offset: int = 0, max_chars: int = DEFAULT_MAX_CHARS,
    ) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(
                self._read_and_track, self._sync_get, artifact_id, offset, max_chars
            )
        except sqlite3.Error as exc:
            return self._store_error_envelope("get", exc)

    def _sync_get(self, artifact_id: str, offset: int, max_chars: int) -> dict[str, Any]:
        meta = self._sync_metadata(artifact_id)
        if meta is None:
            return {"error": "artifact not found"}
        try:
            content = self._sync_content(artifact_id)
        except KeyError:
            return {"error": "artifact not found"}
        offset = max(0, int(offset))
        max_chars = _clamp_max_chars(max_chars)
        text = content[offset:offset + max_chars]
        return _view(meta, _BoundedText(text=text, truncated=offset + max_chars < len(content)))

    async def head(
        self, artifact_id: str, *, lines: int = 80, max_chars: int = DEFAULT_MAX_CHARS,
    ) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(
                self._read_and_track, self._sync_head, artifact_id, lines, max_chars
            )
        except sqlite3.Error as exc:
            return self._store_error_envelope("head", exc)

    def _sync_head(self, artifact_id: str, lines: int, max_chars: int) -> dict[str, Any]:
        meta = self._sync_metadata(artifact_id)
        if meta is None:
            return {"error": "artifact not found"}
        try:
            content_lines = self._sync_content(artifact_id).splitlines()
        except KeyError:
            return {"error": "artifact not found"}
        n = _clamp_lines(lines)
        selected = content_lines[:n]
        bounded = _bound_lines(selected, max_chars, truncated=len(content_lines) > n)
        return _view(meta, bounded)

    async def tail(
        self, artifact_id: str, *, lines: int = 80, max_chars: int = DEFAULT_MAX_CHARS,
    ) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(
                self._read_and_track, self._sync_tail, artifact_id, lines, max_chars
            )
        except sqlite3.Error as exc:
            return self._store_error_envelope("tail", exc)

    def _sync_tail(self, artifact_id: str, lines: int, max_chars: int) -> dict[str, Any]:
        meta = self._sync_metadata(artifact_id)
        if meta is None:
            return {"error": "artifact not found"}
        try:
            content_lines = self._sync_content(artifact_id).splitlines()
        except KeyError:
            return {"error": "artifact not found"}
        n = _clamp_lines(lines)
        selected = content_lines[-n:] if n else []
        bounded = _bound_lines(selected, max_chars, truncated=len(content_lines) > n)
        # When ``selected`` is empty (lines=0 or empty artifact)
        # the previous code produced ``start_line > end_line`` —
        # ``start = len + 1`` while ``end = len``. Signal "no
        # content" via (0, 0) instead so the line-range
        # invariant holds across all return paths.
        if not selected:
            bounded = _BoundedText(bounded.text, bounded.truncated, 0, 0)
        else:
            start = len(content_lines) - len(selected) + 1
            bounded = _BoundedText(
                bounded.text, bounded.truncated, start, len(content_lines),
            )
        return _view(meta, bounded)

    async def grep(
        self,
        artifact_id: str,
        *,
        pattern: str,
        context_lines: int = 10,
        max_matches: int = 10,
        max_chars: int = DEFAULT_MAX_CHARS,
    ) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(
                self._read_and_track, self._sync_grep, artifact_id, pattern,
                context_lines, max_matches, max_chars,
            )
        except sqlite3.Error as exc:
            return self._store_error_envelope("grep", exc)
        except (regex.error, TimeoutError, ValueError) as exc:
            # Defense in depth: ``_sync_grep`` converts these into
            # ``{"error": ...}`` itself, but a pathological-pattern
            # failure must never escape the structured envelope the
            # way the (sibling-bundle) uncaught ``OverflowError`` did.
            logger.warning(
                "grep guard caught %s: %s", type(exc).__name__, exc,
            )
            return {"error": "grep failed: pattern too expensive or invalid"}

    def _sync_grep(
        self, artifact_id: str, pattern: str,
        context_lines: int, max_matches: int, max_chars: int,
    ) -> dict[str, Any]:
        if not pattern:
            return {"error": "pattern is required"}
        if len(pattern) > MAX_GREP_PATTERN_LEN:
            return {
                "error": (
                    f"pattern too long (max {MAX_GREP_PATTERN_LEN} chars)"
                )
            }
        # Compile via the ``regex`` module (not stdlib ``re``) so the
        # per-line ``timeout=`` below can interrupt catastrophic
        # backtracking. No flags: each line is matched as its own
        # string, exactly as the old ``re.search`` did. See the
        # ReDoS-guard note on the constants.
        try:
            compiled = regex.compile(pattern)
        except regex.error as exc:
            return {"error": f"invalid regex pattern: {exc}"}
        meta = self._sync_metadata(artifact_id)
        if meta is None:
            return {"error": "artifact not found"}
        try:
            lines = self._sync_content(artifact_id).splitlines()
        except KeyError:
            return {"error": "artifact not found"}
        ctx = max(0, min(int(context_lines), MAX_GREP_CONTEXT_LINES))
        # ``max_matches=0`` is a legitimate "count, don't return"
        # query — useful when the caller only needs to know
        # whether matches exist. Clamp to ``[0, MAX_GREP_MATCHES]``
        # rather than ``[1, ...]`` so the response can carry
        # ``matches=N, returned_matches=0`` instead of forcing
        # at least one block back.
        cap = max(0, min(int(max_matches), MAX_GREP_MATCHES))

        blocks: list[str] = []
        matches = 0
        for idx, line in enumerate(lines):
            # Per-line ``timeout`` bounds a single catastrophic line to
            # ``GREP_MATCH_TIMEOUT_S`` instead of hanging forever; a
            # blown budget surfaces as a structured error, never a
            # silent partial. Line-oriented matching is preserved.
            try:
                hit = compiled.search(line, timeout=GREP_MATCH_TIMEOUT_S)
            except TimeoutError:
                return {
                    "error": (
                        "grep timed out: pattern too expensive over "
                        "this artifact; narrow the pattern"
                    )
                }
            if not hit:
                continue
            matches += 1
            if len(blocks) < cap:
                start = max(0, idx - ctx)
                end = min(len(lines), idx + ctx + 1)
                blocks.append(
                    f"--- match {matches} lines {start + 1}-{end} ---\n"
                    + "\n".join(lines[start:end])
                )

        bounded = _bound_text(
            "\n\n".join(blocks), max_chars,
            truncated=matches > len(blocks),
        )
        return {
            "artifact": meta,
            "text": bounded.text,
            "truncated": bounded.truncated,
            "matches": matches,
            "returned_matches": len(blocks),
        }

    async def excerpt(
        self,
        artifact_id: str,
        *,
        start_line: int,
        end_line: int,
        max_chars: int = DEFAULT_MAX_CHARS,
    ) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(
                self._read_and_track, self._sync_excerpt, artifact_id, start_line, end_line, max_chars,
            )
        except sqlite3.Error as exc:
            return self._store_error_envelope("excerpt", exc)

    def _sync_excerpt(
        self, artifact_id: str, start_line: int, end_line: int, max_chars: int,
    ) -> dict[str, Any]:
        meta = self._sync_metadata(artifact_id)
        if meta is None:
            return {"error": "artifact not found"}
        try:
            content_lines = self._sync_content(artifact_id).splitlines()
        except KeyError:
            return {"error": "artifact not found"}
        start_line = max(1, int(start_line))
        end_line = max(start_line, int(end_line))
        selected = content_lines[start_line - 1:end_line]
        bounded = _bound_lines(
            selected, max_chars,
            truncated=end_line < len(content_lines),
        )
        if not selected:
            # ``start_line`` past EOF (or the slice happens to be
            # empty for some other reason) — the previous code
            # would emit ``start_line=<requested>, end_line=<len>``
            # which violates start ≤ end. Signal "no content" via
            # (0, 0) consistent with the same pattern in tail().
            bounded = _BoundedText(bounded.text, bounded.truncated, 0, 0)
        else:
            bounded = _BoundedText(
                bounded.text, bounded.truncated,
                start_line, min(end_line, len(content_lines)),
            )
        return _view(meta, bounded)

    # -- internals --------------------------------------------------------

    def _read_and_track(self, read, artifact_id: str, *args: Any) -> dict[str, Any]:
        """Count successful body reads, not metadata, list, or failed grep.

        One indexed update per read. Advisory accounting must not hide a
        payload that was fetched successfully (e.g. on a full disk).
        """
        result = read(artifact_id, *args)
        if "error" not in result:
            try:
                with self._lock:
                    conn = self._connect()
                    with conn:
                        _increment_access(conn, [artifact_id])
            except sqlite3.Error as exc:
                self._store_error_envelope("access accounting", exc)
        return result

    def _sync_content(self, artifact_id: str) -> str:
        with self._lock:
            conn = self._connect()
            row = conn.execute(
                "SELECT content FROM artifacts WHERE id = ?",
                (artifact_id,),
            ).fetchone()
        if row is None:
            raise KeyError(artifact_id)
        return _as_text(row["content"])


# ---------------------------------------------------------------------------
# helpers (private — module-internal, not part of the ABC contract)
# ---------------------------------------------------------------------------


def _typed_distill_response(result, classification, *, cached):
    response = {**result, "cached": cached}
    if classification is None:
        response.pop("classification", None)
    else:
        response["classification"] = classification
    return response


def _utf8(content: Any) -> bytes:
    if not isinstance(content, str):
        raise ValueError("content must be a string")
    return content.encode("utf-8")


def _as_text(content: str | bytes) -> str:
    # Text readers can preview an imported binary artifact without altering
    # the stored original bytes or the reported checksum.
    return content if isinstance(content, str) else content.decode("utf-8", errors="replace")


def _raw_bytes(content: str | bytes) -> bytes:
    return content.encode("utf-8") if isinstance(content, str) else content


def _content_digest(raw: bytes, *, capped: bool = True) -> tuple[int, str]:
    if capped and len(raw) > MAX_ARTIFACT_BYTES:
        raise _AuthorityError("capacity", f"content exceeds maximum size of {MAX_ARTIFACT_BYTES} bytes")
    return len(raw), hashlib.sha256(raw).hexdigest()


def _json_field(value: Any, shape: type, name: str) -> str:
    if not isinstance(value, shape):
        raise ValueError(f"{name} must be {'an object' if shape is dict else 'an array'}")
    try:
        return json.dumps(value, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be JSON-serializable") from exc


def _retry_key(producer: str, key: str | None) -> str | None:
    if key is None:
        return None
    if not isinstance(key, str) or len(key) > 128:
        raise ValueError("idempotency_key must be a string of at most 128 characters")
    # JSON array encoding is injective, even with punctuation in either value.
    return json.dumps([producer, key], separators=(",", ":"))


def _request_hash(operation: str, fields: Any) -> str:
    return hashlib.sha256(json.dumps([operation, fields], sort_keys=True).encode("utf-8")).hexdigest()


def _retry_binding(conn, key: str, digest: str) -> sqlite3.Row | None:
    row = conn.execute(
        """SELECT artifact_id, request_sha256, created_at, publication_result_json
           FROM artifact_idempotency WHERE key = ?""", (key,),
    ).fetchone()
    if row is not None and row["request_sha256"] != digest:
        raise _AuthorityError("conflict", "idempotency key reused for a different request")
    return row


def _remember_request(conn, key, producer, artifact_id, digest, now) -> None:
    conn.execute(
        """INSERT INTO artifact_idempotency(key, producer, artifact_id, request_sha256, created_at)
           VALUES (?, ?, ?, ?, ?)""",
        (key, producer, artifact_id, digest, now),
    )


def _iso_at(instant: float) -> str:
    return datetime.fromtimestamp(instant, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _metadata_fields(artifact: _Artifact) -> dict[str, Any]:
    return {key: value for key, value in vars(artifact).items() if key != "content"}


def _verify_import(conn, artifact: _Artifact) -> None:
    row = conn.execute(
        "SELECT CAST(content AS BLOB), size_bytes, sha256 FROM artifacts WHERE id = ?", (artifact.id,),
    ).fetchone()
    expected = artifact.size_bytes, artifact.sha256
    if row is None or (row[1], row[2]) != expected or _content_digest(row[0], capped=False) != expected:
        # A stored payload that fails read-back verification must roll back
        # the batch; it is not an input row conflict.
        raise sqlite3.DatabaseError("import verification failed")


def _artifact_exists(conn, artifact_id: str) -> bool:
    return conn.execute("SELECT 1 FROM artifacts WHERE id = ?", (artifact_id,)).fetchone() is not None


def _id_taken(conn, artifact_id: str) -> bool:
    return conn.execute(
        """SELECT 1 FROM artifacts WHERE id = ?
           UNION ALL SELECT 1 FROM artifact_reservations WHERE artifact_id = ?
           UNION ALL SELECT 1 FROM store_events WHERE artifact_id = ?
               AND action IN ('delete_artifact', 'expire_reservation')
           LIMIT 1""",
        (artifact_id, artifact_id, artifact_id),
    ).fetchone() is not None


def _allocate_id(conn) -> str:
    while True:
        artifact_id = f"art_{uuid.uuid4().hex[:12]}"
        if not _id_taken(conn, artifact_id):
            return artifact_id


def _insert_artifact(conn, artifact: _Artifact) -> dict[str, Any]:
    row = conn.execute(
        f"""INSERT INTO artifacts (
                id, content, size_bytes, sha256, kind, title, producer, session_id,
                trace_id, content_type, metadata, source_artifacts, extra, ttl, created_at
            ) VALUES (
                :id, :content, :size_bytes, :sha256, :kind, :title, :producer, :session_id,
                :trace_id, :content_type, :metadata, :source_artifacts, :extra, :ttl,
                coalesce(:created_at, {_SQLITE_ISO_NOW})
            ) RETURNING {_METADATA_COLUMNS}""",
        vars(artifact),
    ).fetchone()
    return _row_to_dict(row)


def _import_artifact(item: Any) -> _Artifact:
    if not isinstance(item, dict):
        raise ValueError("import row must be an object")
    artifact_id = item.get("id")
    if not isinstance(artifact_id, str) or not artifact_id:
        raise ValueError("id must be a nonempty string")
    if ("content" in item) == ("content_b64" in item):
        raise ValueError("specify exactly one of content or content_b64")
    if "content_b64" in item:
        raw = base64.b64decode(_utf8(item["content_b64"]), validate=True)
        try:
            content = raw.decode("utf-8")
        except UnicodeDecodeError:
            content = raw
    else:
        content = item["content"]
        raw = _utf8(content)
    size, sha = _content_digest(raw, capped=False)
    if type(item.get("size")) is not int or item["size"] != size or item.get("sha256") != sha:
        raise ValueError("sha256 or size does not match content")
    fields = {
        "kind": item.get("kind"), "title": item.get("title"),
        "producer": item.get("producer", ""), "session_id": item.get("session_id", ""),
        "trace_id": item.get("trace_id", ""), "content_type": item.get("content_type", "text/plain"),
        "created_at": item.get("created_at"),
    }
    for name, value in fields.items():
        if not isinstance(value, str):
            raise ValueError(f"{name} must be a string")
        value.encode("utf-8")  # Reject lone surrogates before binding to SQLite.
    artifact_id.encode("utf-8")
    ttl = item.get("ttl")
    if ttl is not None:
        _utf8(ttl)
    return _Artifact(
        artifact_id, content, size, sha, **fields, ttl=ttl,
        metadata=_json_field(item.get("metadata", {}), dict, "metadata"),
        source_artifacts=_json_field(item.get("source_artifacts", []), list, "source_artifacts"),
        extra=_json_field(item.get("extra", {}), dict, "extra"),
    )


def _compare_import(artifact: _Artifact, existing: dict[str, Any]) -> dict[str, Any]:
    if (
        existing["sha256"] != artifact.sha256 or existing["size_bytes"] != artifact.size_bytes
        or existing["content"] != artifact.content
        and _raw_bytes(existing["content"]) != _raw_bytes(artifact.content)
    ):
        raise _AuthorityError("conflict", "artifact id already has different bytes or checksum")
    differs = any(
        existing[key] != value
        for key, value in vars(artifact).items()
        if key not in {"id", "sha256", "size_bytes", "content", "metadata", "source_artifacts", "extra"}
    )
    for key in ("metadata", "source_artifacts", "extra"):
        try:
            canonical = json.dumps(json.loads(existing[key]), sort_keys=True, allow_nan=False)
        except (TypeError, ValueError):
            differs = True
        else:
            differs |= canonical != getattr(artifact, key)
    return {"status": "identical", **({"identical_metadata_differs": True} if differs else {})}


def _event(conn, at, artifact_id, action, reason, actor, details) -> None:
    conn.execute(
        """INSERT INTO store_events(at, artifact_id, action, reason, actor, details_json)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (at, artifact_id, action, reason, actor, json.dumps(details, sort_keys=True)),
    )


def _increment_access(conn, ids: list[str]) -> None:
    now = time.time()
    conn.executemany(
        """UPDATE artifacts SET access_count = access_count + 1,
           last_access_at = max(coalesce(last_access_at, ?), ?) WHERE id = ?""",
        ((now, now, aid) for aid in ids),
    )


def _find_distillation(conn, first_id, sources_json, mode, purpose, max_chars, many):
    source_predicate = (
        "json(source_artifacts) = json(?) AND json_type(metadata, '$.source_count') = 'integer'"
        if many else
        "json_array_length(source_artifacts) = 1 AND json_type(metadata, '$.source_count') IS NULL"
    )
    return conn.execute(
        f"""SELECT {_METADATA_COLUMNS}, content FROM artifacts
            WHERE kind = 'distillation' AND producer = 'bus'
              AND json_valid(metadata) AND json_valid(source_artifacts)
              AND json_extract(source_artifacts, '$[0]') = ?
              AND json_extract(metadata, '$.mode') = ?
              AND json_extract(metadata, '$.purpose') = ?
              AND json_extract(metadata, '$.max_chars') = ?
              AND json_extract(metadata, '$.distiller_version') = ?
              AND (ttl IS NULL OR ttl > ?) AND {source_predicate}
            ORDER BY ({CREATED_AT_ORDER_KEY}) DESC, rowid DESC LIMIT 1""",
        (first_id, mode, purpose, max_chars, _DISTILLER_VERSION,
         datetime.now(timezone.utc).strftime(_TTL_FORMAT), *((sources_json,) if many else ())),
    ).fetchone()


def _distill_text(content: str, *, mode: str, purpose: str, max_chars: int) -> str:
    """Bus v1 distiller, including its line counting and clipping semantics."""
    lines = content.splitlines()
    body = []
    for line in lines:
        if trimmed := line.rstrip():
            body.append(trimmed)
            if len(body) == 20:
                break
    header = [
        f"mode: {mode or 'brief'}",
        f"purpose: {purpose}" if purpose else "purpose: artifact distillation",
        f"source_lines: {len(lines)}",
        f"source_chars: {len(content)}",
        "",
    ]
    return _bound_text(
        "\n".join(header + (body or ["(artifact is empty)"])), max_chars, truncated=False,
    ).text


def _row_to_dict(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = dict(row)
    for json_field in ("metadata", "source_artifacts", "extra"):
        raw = out.get(json_field)
        if isinstance(raw, str):
            try:
                out[json_field] = json.loads(raw)
            except json.JSONDecodeError:
                # On corrupt JSON, fall back to the empty
                # shape-compatible value (``{}`` for metadata,
                # ``[]`` for source_artifacts) rather than crash
                # the whole list response — a single bad row
                # shouldn't take out the others. The corrupt
                # bytes are gone from the dict but the row is
                # still readable via :meth:`_sync_content` for
                # forensics.
                out[json_field] = [] if json_field == "source_artifacts" else {}
    if not out.get("extra"):
        out.pop("extra", None)
    return out


def _json_member_path(key: str) -> str:
    """Build a SQLite JSON path that reads ``key`` as one literal member.

    Double-quoting the key (``$."<key>"``) forces SQLite's JSON
    path parser to treat ``.``/``[``/``]`` as ordinary characters
    of the member name rather than path syntax, so the match stays
    flat regardless of the key's contents.

    A literal double quote in the key has no representation in this
    syntax: SQLite's JSON-path parser does *not* honor ``""`` as an
    escaped quote (it terminates the quoted member at the first
    ``"`` and the remainder is a parse error / silent ``NULL``).
    Rather than emit a path that can never match, reject such a key
    so the caller gets a clean error envelope. The agent handler
    already constrains keys to ``[A-Za-z0-9_-]+``, so this only
    guards direct backend callers that bypass that validation.
    """
    if '"' in key:
        raise ValueError(
            "metadata key may not contain a double quote: "
            "SQLite JSON paths can't represent it"
        )
    return '$."' + key + '"'


def _epoch_to_iso(ts: float) -> str:
    """Format a ``since`` epoch cutoff as a millisecond ISO-8601 string.

    Matches the millisecond-precision UTC shape that SQLite's
    ``strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`` writes into
    ``created_at``, so the resulting string orders lexically the
    same way the stored values do and ``created_at >= ?`` is a
    correct chronological cutoff.

    Sub-millisecond precision is rounded **up** to the next whole
    millisecond. The cutoff is inclusive (``>=``) and stored rows
    are millisecond-precision, so flooring a fractional cutoff (e.g.
    ``…00.1239Z``) to ``…00.123Z`` would admit rows stamped exactly
    ``…00.123Z`` even though they predate the request. Ceiling to
    ``…00.124Z`` keeps the inclusive comparison exact (``timedelta``
    carries cleanly across second/minute boundaries when the
    millisecond rolls over from ``999``).

    Raises ``ValueError`` for a non-finite or out-of-range ``ts``.
    The agent handler normalizes ``since`` through ``parse_timestamp``
    (which already rejects these), but a direct backend caller that
    bypasses it would otherwise hit a raw ``OverflowError`` / ``OSError``
    from ``fromtimestamp`` — ``list()`` catches ``ValueError`` and turns
    it into a structured error envelope, so re-raising as ``ValueError``
    keeps that path consistent with the rest of the store.
    """
    try:
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError("since is out of the representable timestamp range") from exc
    sub_ms = dt.microsecond % 1000
    if sub_ms:
        dt += timedelta(microseconds=1000 - sub_ms)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _clamp_max_chars(max_chars: int) -> int:
    return max(1, min(int(max_chars), HARD_MAX_CHARS))


def _clamp_lines(lines: int) -> int:
    return max(0, min(int(lines), MAX_HEAD_TAIL_LINES))


def _bound_text(text: str, max_chars: int, *, truncated: bool) -> _BoundedText:
    cap = _clamp_max_chars(max_chars)
    if len(text) <= cap:
        return _BoundedText(text=text, truncated=truncated)
    return _BoundedText(text=text[:cap], truncated=True)


def _bound_lines(lines: list[str], max_chars: int, *, truncated: bool) -> _BoundedText:
    return _bound_text("\n".join(lines), max_chars, truncated=truncated)


def _view(meta: dict[str, Any], bounded: _BoundedText) -> dict[str, Any]:
    """Format a bounded read result the same way the bus does.

    Mirrors :func:`bus.artifacts.view_response`'s shape so the
    response is wire-compatible with what
    :class:`BusBackedArtifactStore` returns from the same call.
    """
    payload: dict[str, Any] = {
        "artifact": meta,
        "text": bounded.text,
        "truncated": bounded.truncated,
    }
    if bounded.start_line is not None:
        payload["start_line"] = bounded.start_line
    if bounded.end_line is not None:
        payload["end_line"] = bounded.end_line
    return payload
