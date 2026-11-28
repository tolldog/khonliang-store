"""Bus-native agent for local artifact storage, indexed documents, and viewing.

Usage::

    # Install into the bus
    python -m store.agent install --id store-primary --bus http://localhost:8788 --config config.yaml

    # Start (normally done by the bus on boot)
    python -m store.agent --id store-primary --bus http://localhost:8788 --config config.yaml

    # Uninstall
    python -m store.agent uninstall --id store-primary --bus http://localhost:8788 --config config.yaml
"""

from __future__ import annotations

import argparse
import asyncio
import hmac
import json
import logging
import math
import os
import re
import sys
import time
from typing import Any, Optional, Tuple

import yaml
from khonliang_bus import BaseAgent, Skill, Welcome, WelcomeEntryPoint, handler

from store.artifacts import artifact_error, operator_import_signature, parse_timestamp, skill_artifact_result
from store.docs.retrieve import DocumentResponseError, budget_error, error_response, retrieve, wire_size
from store.docs.search import index_version, search
from store.lifecycle import LifecyclePolicy, parse_policy
from store.local_store import HARD_MAX_CHARS, LocalArtifactStore, _AuthorityError
from store.viewer import ArtifactRef, PreparedTab, display as viewer_display

logger = logging.getLogger(__name__)


# Bound the work submitted to SQLite by a single viewer request.
_FETCH_CONCURRENCY = 8


def _artifact_db_path(config: dict[str, Any], config_path: str) -> str:
    artifacts = config.get("artifacts")
    db_path = artifacts.get("db_path") if isinstance(artifacts, dict) else None
    if db_path is not None and not isinstance(db_path, str):
        logger.warning(
            "invalid artifacts.db_path=%r in %s — expected string; using default",
            db_path, config_path,
        )
        db_path = None
    return _resolve_db_path(db_path, config_path)


def _read_store_config(config_path: str) -> dict[str, Any]:
    """Read the config mapping; missing or unreadable files use safe defaults."""
    if not config_path:
        return {}
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
    except FileNotFoundError:
        return {}
    except (OSError, yaml.YAMLError) as exc:
        logger.warning(
            "could not read store config %s: %s — using defaults",
            config_path, exc,
        )
        return {}
    return data if isinstance(data, dict) else {}


def _parse_lifecycle_config(section: Any) -> tuple[LifecyclePolicy, float]:
    if not isinstance(section, dict):
        return parse_policy(section), 0
    section = section.copy()
    schedule = section.pop("schedule_seconds", 0)
    if type(schedule) not in (int, float) or not 0 <= schedule < math.inf:
        raise ValueError("lifecycle.schedule_seconds must be a finite nonnegative number")
    return parse_policy(section), float(schedule)


def _resolve_db_path(db_path: Optional[str], config_path: str) -> str:
    """Pick a sensible default if ``db_path`` is unset.

    Default: ``store_artifacts.db`` next to the config file (or
    cwd if no config). Relative paths in the config resolve
    against the config dir so the agent works the same when
    started from a different working directory.
    """
    if db_path:
        if os.path.isabs(db_path):
            return db_path
        base = os.path.dirname(os.path.abspath(config_path)) if config_path else os.getcwd()
        return os.path.join(base, db_path)
    base = os.path.dirname(os.path.abspath(config_path)) if config_path else os.getcwd()
    return os.path.join(base, "store_artifacts.db")


class StoreAgent(BaseAgent):
    """Bus-native agent backed by Store's own SQLite database."""

    # Cold-start orientation surface (fr_khonliang-bus-lib_6a82732c).
    WELCOME = Welcome(
        role="artifact backend + viewer authority",
        mission=(
            "Owns artifact storage — metadata, content, "
            "hash-immutable records — and a browser-rendered viewer for "
            "ad-hoc inspection. Artifacts and indexed documents live in Store's SQLite database."
        ),
        not_responsible_for=[
            "FR / spec / milestone state (developer)",
            "corpus + knowledge store + concept graph (researcher)",
            "code review (reviewer)",
        ],
        entry_points=[
            WelcomeEntryPoint(
                skill="artifact_create",
                when_to_use="persist any payload (large diff, test output, JSON, markdown) — returns a stable artifact_id",
            ),
            WelcomeEntryPoint(
                skill="artifact_get",
                when_to_use="fetch artifact content (clamped to HARD_MAX_CHARS); returns truncated=true when the body exceeds the cap",
            ),
            WelcomeEntryPoint(
                skill="artifact_list",
                when_to_use="browse with filters (kind, producer, session_id, metadata subset-match, since cutoff); newest-first ordering",
            ),
            WelcomeEntryPoint(
                skill="display",
                when_to_use="lazily start a browser-rendered tabbed viewer for one or more artifacts; returns a URL",
            ),
            WelcomeEntryPoint(
                skill="artifact_grep",
                when_to_use="bounded pattern excerpts with context_lines around each match",
            ),
        ],
    )

    agent_id = "store-primary"
    agent_type = "store"
    module_name = "store.agent"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        config = _read_store_config(self.config_path)
        try:
            self._lifecycle_policy, self._maintenance_interval = _parse_lifecycle_config(config.get("lifecycle"))
        except ValueError as exc:
            logger.warning("invalid Store lifecycle config in %s: %s", self.config_path, exc)
            self._lifecycle_policy, self._maintenance_interval = None, 0
        self._maintenance_stop = asyncio.Event()
        self._maintenance_task: asyncio.Task[None] | None = None
        db_path = _artifact_db_path(config, self.config_path)
        logger.info("Store artifact database: %s", db_path)
        self._backend = LocalArtifactStore(db_path)

    async def start(self) -> None:
        if self._maintenance_interval:
            self._maintenance_stop.clear()
            self._maintenance_task = asyncio.create_task(self._scheduled_maintenance())
        try:
            await super().start()
        finally:
            await self._stop_maintenance()

    async def _scheduled_maintenance(self) -> None:
        policy = self._lifecycle_policy
        if policy is None:
            return
        action = "sweep" if policy.enforce else "report"
        while not self._maintenance_stop.is_set():
            try:
                await asyncio.wait_for(self._maintenance_stop.wait(), self._maintenance_interval)
                return
            except TimeoutError:
                pass
            if self._maintenance_stop.is_set():
                return
            report = await self.handle_store_maintenance({"action": action, "dry_run": not policy.enforce})
            if "error" in report:
                logger.warning("scheduled Store maintenance failed: %s", report["error"]["message"])
            else:
                logger.info(
                    "scheduled Store maintenance %s: %d candidates, %d actions applied",
                    action, len(report["candidates"]), report["deleted"],
                )

    async def _stop_maintenance(self) -> None:
        # Stop waiting immediately but let an in-flight SQLite transaction finish
        # before shutdown closes the backend connection.
        self._maintenance_stop.set()
        task = self._maintenance_task
        if task is not None:
            await task
            self._maintenance_task = None

    async def shutdown(self) -> None:
        """Close Store's SQLite connection before disconnecting from the bus."""
        await self._stop_maintenance()
        try:
            await self._backend.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "store backend close raised %s: %s",
                type(exc).__name__, exc,
            )
        await super().shutdown()

    def register_skills(self) -> list[Skill]:
        return [
            Skill(
                "artifact_list",
                "List artifact metadata. Filters: session_id, kind, "
                "producer, metadata (subset/AND match), since "
                "(created_at cutoff); capped by limit over the "
                "filtered set. Does not return content.",
                {
                    "session_id": {"type": "string", "default": ""},
                    "kind": {"type": "string", "default": ""},
                    "producer": {"type": "string", "default": ""},
                    # ``metadata`` and ``since`` intentionally omit a
                    # ``type``: the handler coerces more than one input
                    # shape for each (an object *or* a JSON-encoded
                    # object string; an epoch number *or* a numeric/ISO
                    # string), and the bus schema validator's vocabulary
                    # is single-type — it can't express the union, and a
                    # list-type (``["object","string"]``) would crash the
                    # client-side ``request_typed`` strict validator on an
                    # unhashable-key membership test. Omitting ``type``
                    # makes the validator skip the field (handler does the
                    # real coercion / validation) while the description
                    # carries the accepted shapes for LLM / MCP consumers.
                    "metadata": {
                        "default": {},
                        "description": (
                            "Subset/AND filter: returns only artifacts "
                            "whose stored metadata contains ALL these "
                            "key=value pairs (scalar equality). Accepts an "
                            "object or a JSON-encoded object string. Keys "
                            "are flat identifiers ([A-Za-z0-9_-]+); values "
                            "are scalars (string/number/bool — booleans "
                            "stay distinct from 0/1). A missing or differing "
                            "key excludes the artifact. Filtered in SQL, so "
                            "limit applies over the matched set."
                        ),
                    },
                    "since": {
                        "default": "",
                        "description": (
                            "created_at cutoff (inclusive). Epoch seconds "
                            "(as a number or numeric string) or an ISO-8601 "
                            "timestamp (UTC; naive is assumed UTC, a "
                            "trailing Z is honored); returns only artifacts "
                            "created at or after this time."
                        ),
                    },
                    "limit": {"type": "integer", "default": 20},
                },
                since="0.4.0",
            ),
            Skill(
                "artifact_metadata",
                "Return metadata for a single artifact: size, kind, "
                "producer, content_type, refs.",
                {"id": {"type": "string", "required": True}},
                since="0.4.0",
            ),
            Skill(
                "artifact_get",
                "Bounded character window from a text artifact. "
                "Returns metadata + the slice [offset, offset+max_chars).",
                {
                    "id": {"type": "string", "required": True},
                    "offset": {"type": "integer", "default": 0},
                    "max_chars": {"type": "integer", "default": 4000},
                },
                since="0.4.0",
            ),
            Skill(
                "artifact_head",
                "Bounded beginning of a text artifact (line-based "
                "with a character cap so a single huge line still "
                "respects max_chars).",
                {
                    "id": {"type": "string", "required": True},
                    "lines": {"type": "integer", "default": 80},
                    "max_chars": {"type": "integer", "default": 4000},
                },
                since="0.4.0",
            ),
            Skill(
                "artifact_tail",
                "Bounded end of a text artifact.",
                {
                    "id": {"type": "string", "required": True},
                    "lines": {"type": "integer", "default": 80},
                    "max_chars": {"type": "integer", "default": 4000},
                },
                since="0.4.0",
            ),
            Skill(
                "artifact_grep",
                "Bounded raw regex/substring excerpts, or mode=indexed for FTS5 "
                "section previews (not evidence). Project is a scope, not caller "
                "authentication; trust the loopback-bound Bus.",
                {
                    "id": {"type": "string", "description": "Raw artifact ID (raw mode)."},
                    "pattern": {"type": "string", "description": "Regex/substring (raw mode)."},
                    "mode": {"type": "string", "description": "raw (default) or indexed."},
                    "query": {"type": "string", "description": "FTS5 match expression (indexed mode)."},
                    "project": {"type": "string", "description": "Indexed scope; required unless document_id is provided."},
                    "document_id": {"type": "string"},
                    "limit": {"type": "integer", "description": "Indexed hit limit (default 10, maximum 100)."},
                    "budget_chars": {"type": "integer", "description": "Maximum serialized indexed response characters (default 4000)."},
                    "context_lines": {"type": "integer", "default": 10},
                    "max_matches": {"type": "integer", "default": 10},
                    "max_chars": {"type": "integer", "default": 4000},
                },
                since="0.4.0",
            ),
            Skill(
                "artifact_excerpt",
                "Bounded raw line range, or outline, section and cite modes for "
                "indexed documents. Citations require a pinned version and a quote "
                "anchor. Project is a scope, not authentication; trust the loopback-bound Bus.",
                {
                    "id": {"type": "string", "description": "Raw artifact ID (raw mode)."},
                    "start_line": {"type": "integer", "description": "Inclusive, 1-indexed (raw mode)."},
                    "end_line": {"type": "integer", "description": "Inclusive, 1-indexed (raw mode)."},
                    "mode": {"type": "string", "description": "raw (default), outline, section or cite."},
                    "project": {"type": "string", "description": "Scope; inferred from the ID if omitted."},
                    "document_id": {"type": "string"},
                    "version_id": {"type": "string"},
                    "path": {"type": "array", "description": "Exact heading segments {label, level, ordinal}."},
                    "body_hash": {"type": "string"},
                    "anchor": {"type": "object", "description": "Versioned quote selector with exact, prefix, suffix and optional byte offset hint."},
                    "cursor": {"type": "string", "description": "Resume a pinned outline/section page."},
                    "budget_chars": {"type": "integer", "description": "Maximum serialized indexed response characters (default 4000)."},
                    "max_chars": {"type": "integer", "default": 4000},
                },
                since="0.4.0",
            ),
            Skill(
                "artifact_create",
                "Persist a new artifact in the store. Returns the "
                "new artifact's metadata (id, sha256, size_bytes, "
                "created_at, …) on success or {error: ...} on "
                "validation failure (missing kind/title, oversized "
                "content, duplicate id). Document publication also returns document_id, "
                "version_id, created and republished (an existing version became head again).",
                {
                    "kind": {"type": "string", "required": True},
                    "title": {"type": "string", "required": True},
                    "content": {"type": "string", "required": True},
                    "producer": {"type": "string", "default": ""},
                    "session_id": {"type": "string", "default": ""},
                    "trace_id": {"type": "string", "default": ""},
                    "content_type": {
                        "type": "string", "default": "text/plain",
                    },
                    "metadata": {"type": "object", "default": {}},
                    "source_artifacts": {
                        "type": "array", "default": [],
                    },
                    "id": {
                        "type": "string", "default": "",
                        "description": (
                            "Optional caller-supplied id; "
                            "auto-generated when empty."
                        ),
                    },
                    "ttl": {"type": "string", "default": ""},
                    "idempotency_key": {"type": "string", "description": "Producer-scoped retry key, up to 128 chars."},
                    "hold": {"type": "object", "description": "Optional {holder, reason, lease_seconds?}, registered atomically with the artifact."},
                    "document": {"type": "object", "description": "Index Markdown/plain text in a project scope: {project, owner, title, media_type, source_locator?, legacy_id?, legacy_id_kind?}."},
                },
                since="0.5.0",
            ),
            Skill(
                "artifact_import",
                "Operator-only immutable, byte-complete artifact import. Dry runs audit decisions but write no artifacts.",
                {
                    "rows": {"type": "array", "required": True},
                    "dry_run": {"type": "boolean", "default": False},
                    "operator_timestamp": {"type": "integer", "required": True},
                    "operator_nonce": {"type": "string", "required": True},
                    "operator_signature": {"type": "string", "required": True},
                },
            ),
            Skill(
                "artifact_reserve",
                "Reserve a Store-issued ID. ttl is a reservation duration in seconds (default: 3600).",
                {
                    "kind": {"type": "string", "required": True},
                    "producer": {"type": "string", "required": True},
                    "session_id": {"type": "string", "required": True},
                    "ttl": {"type": "integer"},
                    "idempotency_key": {"type": "string", "description": "Producer-scoped retry key, up to 128 chars."},
                },
            ),
            Skill(
                "artifact_commit",
                "Publish content to a live reservation and return its ID, hash and byte size.",
                {
                    "id": {"type": "string", "required": True},
                    "content": {"type": "string", "required": True},
                    "title": {"type": "string"},
                    "metadata": {"type": "object"},
                    "hold": {"type": "object", "description": "Optional {holder, reason, lease_seconds?}, registered atomically with publication."},
                },
            ),
            Skill(
                "artifact_hold",
                "Register or renew a hold. Without a lease_seconds duration the hold is permanent.",
                {
                    "id": {"type": "string", "required": True},
                    "holder": {"type": "string", "required": True},
                    "reason": {"type": "string", "required": True},
                    "lease_seconds": {"type": "number", "description": "Positive duration in seconds."},
                },
            ),
            Skill(
                "artifact_release",
                "Release a holder's protection; releasing an absent hold is safe.",
                {
                    "id": {"type": "string", "required": True},
                    "holder": {"type": "string", "required": True},
                },
            ),
            Skill(
                "artifact_holds",
                "List all current holders and reasons for an artifact.",
                {"id": {"type": "string", "required": True}},
            ),
            Skill(
                "artifact_distill",
                "Persist or reuse a deterministic bounded digest of a Store artifact.",
                {"id": {"type": "string", "required": True}, **_distill_parameters(4000)},
            ),
            Skill(
                "artifact_distill_many",
                "Persist a bounded handoff digest of several Store artifacts in the supplied order.",
                {"ids": {"type": "array", "required": True}, **_distill_parameters(8000)},
            ),
            Skill(
                "store_maintenance",
                "Report Store lifecycle candidates and reasons, or sweep them when enforcement is enabled. Defaults to dry run.",
                {
                    "action": {"type": "string", "enum": ["report", "sweep"], "default": "report"},
                    "dry_run": {"type": "boolean", "default": True},
                },
            ),
            Skill(
                "display",
                "Open (or reuse) the in-process viewer and register "
                "the supplied artifacts as tabs. Returns the viewer URL "
                "plus the new session_id and tab_ids. Renders by "
                "content_type — markdown, JSON, graphviz, code, plain "
                "text — extensible by registering new renderers.",
                {
                    "artifacts": {
                        # The handler accepts either a JSON-encoded
                        # string or a structured list (objects of
                        # {id, view_hint?} or bare id strings).
                        # Advertised as 'string|list' so bus clients
                        # that pass structured args don't trip a
                        # client-side validator that only expected
                        # one or the other.
                        "type": "string|list",
                        "required": True,
                        "description": (
                            "List of artifact refs OR JSON-encoded "
                            "string of the same. Each entry is either "
                            "an artifact id string OR an object "
                            "{id, view_hint?}. Comma-separated bare "
                            "ids are also accepted as a fallback."
                        ),
                    },
                    "layout": {
                        "type": "string",
                        "default": "tabs",
                        "description": (
                            "Currently only 'tabs' is implemented; "
                            "'split' is reserved for a follow-up FR "
                            "and rejected with a clear error today."
                        ),
                    },
                },
                since="0.3.0",
            ),
        ]

    # -- artifact read skills ---------------------------------------------

    @handler("artifact_list")
    async def handle_artifact_list(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            limit = _int_arg(args, "limit", 20)
            metadata_filter = _parse_metadata_filter(args.get("metadata"))
            since = parse_timestamp(args.get("since"))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        items = await self._backend.list(
            session_id=str(args.get("session_id") or ""),
            kind=str(args.get("kind") or ""),
            producer=str(args.get("producer") or ""),
            limit=limit,
            metadata=metadata_filter,
            since=since,
        )
        # Pass error envelopes through verbatim — wrapping them as
        # {"artifacts": {"error": ...}} would let a callsite that
        # only checks for the top-level "error" key happily render
        # an "outage" envelope as a (corrupted) artifact list.
        if isinstance(items, dict) and "error" in items:
            return skill_artifact_result(items)
        return {"artifacts": items}

    @handler("artifact_metadata")
    async def handle_artifact_metadata(self, args: dict[str, Any]) -> dict[str, Any]:
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        return skill_artifact_result(await self._backend.metadata(artifact_id))

    @handler("artifact_get")
    async def handle_artifact_get(self, args: dict[str, Any]) -> dict[str, Any]:
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        try:
            offset = _int_arg(args, "offset", 0)
            max_chars = _int_arg(args, "max_chars", 4000)
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        return skill_artifact_result(await self._backend.get(
            artifact_id, offset=offset, max_chars=max_chars,
        ))

    @handler("artifact_head")
    async def handle_artifact_head(self, args: dict[str, Any]) -> dict[str, Any]:
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        try:
            lines = _int_arg(args, "lines", 80)
            max_chars = _int_arg(args, "max_chars", 4000)
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        return skill_artifact_result(await self._backend.head(
            artifact_id, lines=lines, max_chars=max_chars,
        ))

    @handler("artifact_tail")
    async def handle_artifact_tail(self, args: dict[str, Any]) -> dict[str, Any]:
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        try:
            lines = _int_arg(args, "lines", 80)
            max_chars = _int_arg(args, "max_chars", 4000)
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        return skill_artifact_result(await self._backend.tail(
            artifact_id, lines=lines, max_chars=max_chars,
        ))

    @handler("artifact_grep")
    async def handle_artifact_grep(self, args: dict[str, Any]) -> dict[str, Any]:
        if args.get("mode", "raw") != "raw":
            return await self._document_read(args, indexed_search=True)
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        pattern = str(args.get("pattern") or "")
        if not pattern:
            return artifact_error("invalid", "pattern is required")
        try:
            context_lines = _int_arg(args, "context_lines", 10)
            max_matches = _int_arg(args, "max_matches", 10)
            max_chars = _int_arg(args, "max_chars", 4000)
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        return skill_artifact_result(await self._backend.grep(
            artifact_id,
            pattern=pattern,
            context_lines=context_lines,
            max_matches=max_matches,
            max_chars=max_chars,
        ))

    @handler("artifact_excerpt")
    async def handle_artifact_excerpt(self, args: dict[str, Any]) -> dict[str, Any]:
        if args.get("mode", "raw") != "raw":
            return await self._document_read(args, indexed_search=False)
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        try:
            start = _required_int(args, "start_line")
            end = _required_int(args, "end_line")
            max_chars = _int_arg(args, "max_chars", 4000)
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        return skill_artifact_result(await self._backend.excerpt(
            artifact_id, start_line=start, end_line=end, max_chars=max_chars,
        ))

    async def _document_read(self, args: dict[str, Any], *, indexed_search: bool) -> dict[str, Any]:
        budget = 4000
        try:
            budget = min(_int_arg(args, "budget_chars", budget), HARD_MAX_CHARS)
            if budget < 1:
                raise budget_error()
            mode = _required_string(args, "mode")
            allowed = {"indexed"} if indexed_search else {"outline", "section", "cite"}
            if mode not in allowed:
                raise DocumentResponseError("invalid", "unsupported document mode")
            storage = _document_storage()
            identifiers = {key: _optional_string(args, key) or None for key in ("project", "document_id")}
            if indexed_search:
                query = _required_string(args, "query")
                limit = _int_arg(args, "limit", 10)
            else:
                identifiers.update({key: _optional_string(args, key) for key in (
                    "version_id", "body_hash", "cursor",
                )})

            def read() -> dict[str, Any]:
                with self._backend._lock:
                    conn = self._backend._connect()
                    try:
                        if indexed_search:
                            return search(conn, query, limit=limit, budget=budget, **identifiers)
                        return retrieve(
                            conn, mode=mode, budget=budget,
                            path=args.get("path"), anchor=args.get("anchor"), **identifiers,
                        )
                    except (DocumentResponseError, storage.DocumentError) as exc:
                        raise _AuthorityError(exc.code, str(exc)) from exc

            result = await self._backend._run_authority(read)
            if "error" in result and wire_size(result) > budget:
                error = result["error"]
                return error_response(error["code"], error.get("message", ""), budget)
            return result
        except DocumentResponseError as exc:
            return error_response(exc.code, str(exc), budget)
        except ValueError as exc:
            return error_response("invalid", str(exc), budget)

    # -- artifact write skill ---------------------------------------------

    @handler("artifact_create")
    async def handle_artifact_create(self, args: dict[str, Any]) -> dict[str, Any]:
        kind = str(args.get("kind") or "").strip()
        if not kind:
            return artifact_error("invalid", "kind is required")
        if kind == "distillation":
            return artifact_error("invalid", "kind='distillation' is reserved; use artifact_distill")
        title = str(args.get("title") or "").strip()
        if not title:
            return artifact_error("invalid", "title is required")
        content = args.get("content")
        if not isinstance(content, str):
            return artifact_error("invalid", "content must be a string")
        # ``key in args`` rather than ``args.get(...) or default`` so a
        # caller-supplied falsey-but-invalid value (e.g.
        # ``metadata: []`` or ``source_artifacts: 0``) still trips the
        # isinstance check below instead of being silently coerced
        # to the default and waved through.
        metadata = args["metadata"] if "metadata" in args else {}
        if not isinstance(metadata, dict):
            return artifact_error("invalid", "metadata must be an object")
        sources = args["source_artifacts"] if "source_artifacts" in args else []
        if not isinstance(sources, list):
            return artifact_error("invalid", "source_artifacts must be an array")
        # ``id`` overlaps with the bus's wire field name; "" → auto.
        artifact_id = str(args.get("id") or "").strip()
        ttl = str(args.get("ttl") or "").strip() or None
        try:
            retry = _optional_string(args, "idempotency_key")
            hold = args.get("hold")
            document = args.get("document")
            on_create, media_type = (
                _document_create_callback(document, content) if document is not None else (None, "text/plain")
            )
            return await self._backend.create(
                kind=kind,
                title=title,
                content=content,
                producer=str(args.get("producer") or ""),
                session_id=str(args.get("session_id") or ""),
                trace_id=str(args.get("trace_id") or ""),
                content_type=str(args.get("content_type") or media_type),
                metadata=metadata,
                source_artifacts=[str(s) for s in sources],
                artifact_id=artifact_id,
                ttl=ttl,
                idempotency_key=retry,
                hold=hold,
                on_create=on_create,
                idempotency_context=document,
            )
        except DocumentResponseError as exc:
            return artifact_error(exc.code, str(exc))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_import")
    async def handle_artifact_import(self, args: dict[str, Any]) -> dict[str, Any]:
        secret = os.environ.get("KHONLIANG_STORE_IMPORT_SECRET")
        rows = args.get("rows")
        dry_run = args.get("dry_run", False)
        timestamp = args.get("operator_timestamp")
        nonce = args.get("operator_nonce")
        signature = args.get("operator_signature")
        if not (
            secret and isinstance(rows, list) and type(dry_run) is bool
            and type(timestamp) is int and abs(int(time.time()) - timestamp) <= 300
            and isinstance(nonce, str) and re.fullmatch(r"[0-9a-f]{32}", nonce)
            and isinstance(signature, str) and re.fullmatch(r"[0-9a-f]{64}", signature)
        ):
            return artifact_error("invalid", "operator import authorization required")
        try:
            expected = await asyncio.to_thread(
                operator_import_signature, secret, rows, dry_run, timestamp, nonce,
            )
        except (TypeError, ValueError):
            return artifact_error("invalid", "operator import payload is not valid JSON")
        if not hmac.compare_digest(signature, expected):
            return artifact_error("invalid", "operator import authorization required")
        return await self._backend.import_rows(rows, dry_run=dry_run, nonce=nonce)

    @handler("artifact_reserve")
    async def handle_artifact_reserve(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._backend.reserve(
                _required_string(args, "kind"),
                _required_string(args, "producer", allow_empty=True),
                _required_string(args, "session_id", allow_empty=True),
                None if args.get("ttl") is None else _required_int(args, "ttl"),
                idempotency_key=_optional_string(args, "idempotency_key"),
            )
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_commit")
    async def handle_artifact_commit(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._backend.commit(
                _required_string(args, "id"), _required_string(args, "content", allow_empty=True),
                title=_optional_string(args, "title"), metadata=args.get("metadata"),
                hold=args.get("hold"),
            )
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_hold")
    async def handle_artifact_hold(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._backend.hold(
                *(_required_string(args, key) for key in ("id", "holder", "reason")),
                lease_seconds=args.get("lease_seconds"),
            )
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_release")
    async def handle_artifact_release(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._backend.release(_required_string(args, "id"), _required_string(args, "holder"))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_holds")
    async def handle_artifact_holds(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._backend.holds(_required_string(args, "id"))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_distill")
    async def handle_artifact_distill(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            return await self._backend.distill(_required_string(args, "id"), **_distill_args(args, 4000))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_distill_many")
    async def handle_artifact_distill_many(self, args: dict[str, Any]) -> dict[str, Any]:
        ids = args.get("ids")
        if not isinstance(ids, list) or not ids or any(not isinstance(aid, str) or not aid for aid in ids):
            return artifact_error("invalid", "ids must be a nonempty array of artifact IDs")
        try:
            return await self._backend.distill_many(ids, **_distill_args(args, 8000))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("store_maintenance")
    async def handle_store_maintenance(self, args: dict[str, Any]) -> dict[str, Any]:
        action = args.get("action", "report")
        dry_run = args.get("dry_run", True)
        if action not in ("report", "sweep"):
            return artifact_error("invalid", "action must be report or sweep")
        if type(dry_run) is not bool:
            return artifact_error("invalid", "dry_run must be a boolean")
        policy = self._lifecycle_policy
        if policy is None:
            return artifact_error("unavailable", "invalid Store lifecycle configuration")
        return await self._backend.maintenance(policy, action, dry_run)

    # -- display ----------------------------------------------------------

    @handler("display")
    async def handle_display(self, args: dict[str, Any]) -> dict[str, Any]:
        raw = args.get("artifacts")
        try:
            refs = _parse_artifact_refs(raw)
        except ValueError as exc:
            return {"error": str(exc)}
        if not refs:
            return {"error": "artifacts is required (non-empty list)"}

        layout = str(args.get("layout") or "tabs").strip().lower() or "tabs"
        if layout != "tabs":
            return {
                "error": (
                    f"layout={layout!r} not supported yet; only 'tabs' is "
                    "implemented (split-pane is a follow-up FR)"
                )
            }

        # Pre-fetch every artifact while we're still on the event
        # loop — keeps the HTTP server thread free of cross-loop
        # plumbing. Bound concurrent reads to avoid flooding SQLite.
        sem = asyncio.Semaphore(_FETCH_CONCURRENCY)

        async def _fetch_one(ref: ArtifactRef) -> PreparedTab:
            async with sem:
                try:
                    content_type, body, metadata = await self._fetch_for_viewer(ref.id)
                except Exception as exc:  # noqa: BLE001
                    content_type = "text/plain"
                    body = (
                        f"Failed to fetch artifact {ref.id}:\n"
                        f"{type(exc).__name__}: {exc}"
                    ).encode("utf-8")
                    metadata = {"fetch_error": True}
            return PreparedTab(
                artifact=ref,
                content_type=content_type,
                body=body,
                metadata=metadata,
            )

        prepared = list(
            await asyncio.gather(*[_fetch_one(r) for r in refs])
        )

        # Server start (and the actual session register) is sync —
        # offload so a slow first-time bind doesn't stall the loop.
        loop = asyncio.get_running_loop()
        try:
            result = await loop.run_in_executor(
                None,
                lambda: viewer_display(prepared, layout=layout),
            )
        except Exception as exc:  # noqa: BLE001
            return {"error": f"viewer display failed: {exc}"}
        return result

    async def _fetch_for_viewer(
        self, artifact_id: str
    ) -> Tuple[str, bytes, dict[str, Any]]:
        """Read a bounded tab body and renderer metadata from SQLite."""
        payload = await self._backend.get(artifact_id, max_chars=HARD_MAX_CHARS)
        if "error" in payload:
            raise RuntimeError(payload["error"])
        artifact = payload["artifact"]
        return artifact["content_type"], payload["text"].encode("utf-8"), artifact["metadata"]


def _required_id(args: dict[str, Any]) -> str:
    """Preserve literal IDs, including any imported legacy whitespace."""
    return str(args.get("id") or "")

def _required_string(args: dict[str, Any], key: str, *, allow_empty: bool = False) -> str:
    value = args.get(key)
    if not isinstance(value, str) or (not allow_empty and not value):
        raise ValueError(f"{key} must be {'a string' if allow_empty else 'a nonempty string'}")
    return value


def _optional_string(args: dict[str, Any], key: str) -> str | None:
    return None if args.get(key) is None else _required_string(args, key, allow_empty=True)


def _document_storage():
    # Keep raw artifact skills usable with older bus-lib releases and when
    # Store's document storage module has not been installed.
    try:
        import khonliang_bus.docindex
        from store.docs import storage
    except ImportError as exc:
        if getattr(exc, "name", None) not in {
            "khonliang_bus", "khonliang_bus.docindex", "store.docs", "store.docs.storage",
        }:
            raise
        raise DocumentResponseError("unavailable", "document indexing is not installed") from exc
    return storage


def _document_create_callback(document: Any, content: str):
    if not isinstance(document, dict):
        raise ValueError("document must be an object")
    fields = {key: _required_string(document, key) for key in ("project", "owner", "title", "media_type")}
    media_type = fields["media_type"]
    if media_type not in {"text/markdown", "text/plain"}:
        raise ValueError("document media_type must be text/markdown or text/plain")
    source_locator = _optional_string(document, "source_locator")
    legacy_id = _optional_string(document, "legacy_id")
    id_kind = _optional_string(document, "legacy_id_kind")
    if legacy_id == "" or id_kind == "" or (id_kind is not None and legacy_id is None):
        raise ValueError("legacy_id and any legacy_id_kind must be nonempty")
    legacy = (id_kind, legacy_id) if id_kind is not None else legacy_id
    storage = _document_storage()

    def publish(conn, result: dict[str, Any]) -> None:
        try:
            indexed = storage.ingest_text(
                conn, **fields, text=content, source_locator=source_locator, legacy=legacy,
                raw_artifact_id=result["id"], on_version_published=index_version,
            )
        except (DocumentResponseError, storage.DocumentError) as exc:
            raise _AuthorityError(exc.code, str(exc)) from exc
        result.update({field: indexed[field] for field in ("document_id", "version_id", "created", "republished")})

    return publish, media_type


def _distill_parameters(default_chars: int) -> dict[str, Any]:
    return {
        "mode": {"type": "string", "default": "brief"},
        "purpose": {"type": "string", "default": ""},
        "max_chars": {"type": "integer", "default": default_chars},
        "cache": {"type": "boolean"},
        "cache_ttl_seconds": {"type": "integer"},
    }


def _distill_args(args: dict[str, Any], default_chars: int) -> dict[str, Any]:
    result: dict[str, Any] = {
        "mode": "brief" if "mode" not in args else _required_string(args, "mode", allow_empty=True),
        "purpose": "" if "purpose" not in args else _required_string(args, "purpose", allow_empty=True),
        "max_chars": _int_arg(args, "max_chars", default_chars),
    }
    if "cache" in args:
        cache = args["cache"]
        if isinstance(cache, str):
            value = cache.strip().lower()
            if value in ("true", "1", "yes"):
                cache = True
            elif value in ("false", "0", "no", ""):
                cache = False
        if not isinstance(cache, bool):
            raise ValueError("cache must be a boolean")
        result["cache"] = cache
    if args.get("cache_ttl_seconds") is not None:
        result["cache_ttl_seconds"] = _required_int(args, "cache_ttl_seconds")
    return result


def _coerce_int(name: str, value: Any) -> int:
    """Coerce a non-empty value to int with the project's strict policy.

    Reject:

    * ``bool`` — ``True``/``False`` would silently become 1/0
      because ``bool`` is a subclass of ``int`` in Python.
    * Non-integer floats (``1.9`` would silently truncate to ``1``
      via ``int()`` and change the request — different from what
      the caller asked for).

    Accept integer-valued floats (``1.0`` → ``1``) since JSON
    can serialize ``1`` as either ``1`` or ``1.0`` depending on
    the encoder; treating them as equivalent is friendlier than
    rejecting a wire-format quirk. String-typed numerics
    (``"100"``) coerce normally.

    Raises ``ValueError`` with a per-arg message on any other
    shape; the caller wraps it in an ``{"error": ...}`` envelope.
    """
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer")
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"{name} must be an integer")
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _int_arg(args: dict[str, Any], name: str, default: int) -> int:
    """Coerce ``args[name]`` to int.

    Missing / empty values fall back to ``default``. Provided
    values pass through :func:`_coerce_int` for the bool / non-
    integer-float / non-numeric rejection policy. Silently
    swallowing junk input would change request semantics (e.g.
    ``offset='abc'`` becoming ``offset=0``) and is exactly the
    kind of corruption that's hard to debug after the fact.
    """
    value = args.get(name)
    if value is None or value == "":
        return default
    return _coerce_int(name, value)


def _required_int(args: dict[str, Any], name: str) -> int:
    """Like :func:`_int_arg` but with no default — missing is an error.

    Used for required positional integers (``start_line`` /
    ``end_line``) where falling back to a default would change the
    request rather than fail loudly.
    """
    value = args.get(name)
    if value is None or value == "":
        raise ValueError(f"{name} is required")
    return _coerce_int(name, value)


# Metadata-filter keys map onto a SQLite JSON path (``$.<key>``).
# Restricting to a flat identifier charset keeps the match flat —
# a key containing ``.``/``[``/``]`` would otherwise be read as a
# nested-path traversal, which is explicitly out of scope for this
# first cut (flat key=value AND only).
_META_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _parse_metadata_filter(raw: Any) -> Optional[dict[str, Any]]:
    """Validate the ``metadata`` arg into a flat scalar filter dict.

    Accepts a dict (structured bus arg) or a JSON-encoded object
    string. Returns ``None`` for absent / empty input (no filter).
    Enforces the first-cut contract:

    * keys are flat identifiers (``[A-Za-z0-9_-]+``);
    * values are scalars (``str`` / ``int`` / ``float`` / ``bool``).

    Anything else — a non-object, a nested/array/``null`` value, a
    path-shaped key — raises ``ValueError`` so the handler emits a
    structured error envelope instead of silently dropping or
    mis-applying the filter.
    """
    if raw is None or raw == "":
        return None
    value: Any = raw
    if isinstance(raw, str):
        try:
            value = json.loads(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError("metadata filter must be a JSON object") from exc
    if not isinstance(value, dict):
        raise ValueError(
            f"metadata filter must be a JSON object, got {type(value).__name__}"
        )
    if not value:
        return None
    for key, val in value.items():
        if not isinstance(key, str) or not _META_KEY_RE.match(key):
            raise ValueError(
                "metadata filter keys must be non-empty and match "
                "[A-Za-z0-9_-]+ (flat key=value match only)"
            )
        # ``bool`` first: it's an ``int`` subclass, so the
        # isinstance check below would accept it anyway, but calling
        # it out keeps the accepted-scalar set explicit.
        if isinstance(val, bool):
            continue
        if not isinstance(val, (str, int, float)):
            raise ValueError(
                "metadata filter values must be scalars (str, number, bool)"
            )
        # Integers are bound straight into SQLite, which only holds
        # signed 64-bit values. A larger magnitude raises OverflowError
        # deep in the bound-param path — reject it here so the failure
        # is attributed to the bad input rather than escaping the
        # backend's structured-error envelope.
        if isinstance(val, int) and not (-(2 ** 63) <= val < 2 ** 63):
            raise ValueError(
                "metadata filter integer values must fit in signed 64 bits"
            )
    return value


def _parse_artifact_refs(raw: Any) -> list[ArtifactRef]:
    """Coerce the bus arg into a list of :class:`ArtifactRef`.

    Accepts:
    * a JSON list of strings (artifact ids)
    * a JSON list of objects ``{id, view_hint?}``
    * a comma-separated string of bare ids (fallback for shells)
    """
    if raw in (None, ""):
        return []
    items: Any = raw
    if isinstance(raw, str):
        try:
            items = json.loads(raw)
        except (TypeError, ValueError):
            # Fall back to comma-split.
            return [
                ArtifactRef(id=tok.strip())
                for tok in raw.split(",")
                if tok.strip()
            ]
    if not isinstance(items, list):
        raise ValueError(
            f"artifacts must be a JSON list (or comma-separated string), "
            f"got {type(items).__name__}"
        )
    refs: list[ArtifactRef] = []
    for entry in items:
        if isinstance(entry, str):
            ref_id = entry.strip()
            if ref_id:
                refs.append(ArtifactRef(id=ref_id))
        elif isinstance(entry, dict):
            ref_id = str(entry.get("id") or "").strip()
            if not ref_id:
                raise ValueError(f"artifact entry missing 'id': {entry!r}")
            hint = str(entry.get("view_hint") or "").strip()
            refs.append(ArtifactRef(id=ref_id, view_hint=hint))
        else:
            raise ValueError(
                f"artifact entry must be str or dict, got {type(entry).__name__}"
            )
    return refs


def main() -> None:
    from khonliang_bus import add_version_flag

    # Omit `prog` so argparse derives it from argv[0]. The package
    # installs a `khonliang-store` console script AND is runnable via
    # `python -m store.agent`; hard-coding one name makes the
    # --help output misleading when invoked via the other path.
    parser = argparse.ArgumentParser(
        description="khonliang-store bus agent",
    )
    add_version_flag(parser)
    parser.add_argument(
        "command",
        nargs="?",
        choices=["install", "uninstall"],
        help="install or uninstall from the bus",
    )
    parser.add_argument("--id", default="store-primary")
    parser.add_argument("--bus", default="http://localhost:8788")
    parser.add_argument("--config", default="config.yaml")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )

    if args.command in ("install", "uninstall"):
        StoreAgent.from_cli(
            [
                args.command,
                "--id", args.id,
                "--bus", args.bus,
                "--config", args.config,
            ]
        )
        return

    agent = StoreAgent(
        agent_id=args.id,
        bus_url=args.bus,
        config_path=args.config,
    )
    asyncio.run(agent.start())


if __name__ == "__main__":
    main()
