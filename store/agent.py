"""Store agent — Phase 1 scaffold + Phase 2 reads + Phase 3 viewer.

Phase 1 (``fr_store_4ea7d48b``) shipped the registered-but-empty
shell: subclass of :class:`BaseAgent`, ``agent_type = "store"``,
install/uninstall CLI matching the developer and reviewer pattern.
Phase 3 (``fr_store_d22556bb``) added the first real skill,
``display(artifacts)``, which lazily starts an HTTP viewer in a
worker thread and returns a URL the caller can open in a browser.
Phase 2 (``fr_store_08c1c6b2``) adds the artifact read surface:
``artifact_get``, ``artifact_list``, ``artifact_metadata``,
``artifact_head``, ``artifact_tail``, ``artifact_grep``,
``artifact_excerpt``, all routed through an
:class:`ArtifactBackend` that today proxies to the bus's REST
surface. Phase 4 will swap in a SQLite-backed local backend
without touching the skill surface or the viewer.

Current skill surface:
    - ``health_check`` — inherited from :class:`BaseAgent`.
    - ``display(artifacts, layout='tabs')`` — lazy-start viewer,
      register tabs, return ``{url, session_id, tab_ids}``.
    - ``artifact_get``, ``artifact_list``, ``artifact_metadata``,
      ``artifact_head``, ``artifact_tail``, ``artifact_grep``,
      ``artifact_excerpt`` — bus-backed reads, response shape
      mirrors what bus emits today.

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
import sqlite3
import sys
import time
from contextlib import contextmanager, suppress
from contextvars import Context
from pathlib import Path
from typing import Any, Optional, Tuple

import yaml
from khonliang_bus import BaseAgent, Skill, Welcome, WelcomeEntryPoint, handler
from khonliang_bus.context import current_request, origin_is_trusted

from store.artifacts import (
    ArtifactBackend, BusBackedArtifactStore, artifact_error,
    operator_import_signature, parse_timestamp, skill_artifact_result,
)
from store.composite import CompositeArtifactBackend
from store.distill.client import DistillConfig
from store.docs import DocumentError, DocumentInvalid, DocumentNotFound, DocumentUnavailable
from store.docs.blobs import RESPONSE_LIMIT, BlobConfig, BlobStore
from store.docs.retrieve import DocumentResponseError, budget_error, error_response, retrieve, wire_size
from store.docs.search import index_version, search, search_blobs
from store.lifecycle import LifecyclePolicy, parse_policy
from store.local_store import HARD_MAX_CHARS, LocalArtifactStore, MAX_LIST_LIMIT, _AuthorityError
from store.sensitivity import PRIVATE, Sensitivity, artifact_is_private, private_artifact, private_view
from store.review.delivery import Delivery
from store.review.items import Stale
from store.review.ledger import Ledger
from store.viewer import ArtifactRef, PreparedTab, display as viewer_display
from store.viewer.review_site import ReviewSite
from store.viewer.server import ViewerServer, blob_url, set_artifact_visibility, set_blob_provider
from store.viewer.state import SessionRegistry, Tab

logger = logging.getLogger(__name__)


# Cap on parallel artifact fetches per display() call. Tuned for
# "interactive viewer call against a single bus" rather than batch
# ingest — pick something low enough that a 50-tab display doesn't
# burst into 50 simultaneous bus requests, but high enough that
# latency-bound (rather than CPU-bound) fetches don't serialize.
_FETCH_CONCURRENCY = 8

# Per-tab content cap for the viewer fetch. Sized so the renderer
# sees the artifact body in full for any artifact under ~2 MiB —
# orders of magnitude above the ``max_chars=4000`` token-budget
# default the read skills use. A larger artifact will be truncated
# at this boundary; the alternative (no cap, or a streamed body)
# would let a single huge artifact dominate the viewer's process
# memory, and the renderer pipeline assumes bytes-in-memory anyway.
_VIEWER_FETCH_CAP_CHARS = 2_000_000


def _build_backend(
    *, config_path: str, bus_url: str, config: dict[str, Any] | None = None,
) -> ArtifactBackend:
    """Construct the artifact backend from YAML config.

    Reads ``[artifacts] backend`` (one of ``bus``, ``local``,
    ``composite``) and — for the local + composite backends —
    ``[artifacts] db_path`` (relative paths resolve against the
    config file's directory). Defaults to the bus-backed
    read-only proxy so existing deployments keep working
    without a config change.

    The selection lives here rather than in ``__init__`` so tests
    can call :meth:`StoreAgent.set_backend` without touching disk
    and so the agent process surfaces a clear log line about
    which backend is in use at startup.
    """
    if config is None:
        config = _read_store_config(config_path)
    cfg = config.get("artifacts")
    if not isinstance(cfg, dict):
        cfg = {}
    backend_value = _str_or_none(cfg, "backend", config_path)
    backend_kind = (backend_value or "bus").strip().lower()
    if backend_kind == "local":
        db_path_value = _str_or_none(cfg, "db_path", config_path)
        db_path = _resolve_db_path(db_path_value, config_path)
        logger.info("store backend: local (db_path=%s)", db_path)
        return LocalArtifactStore(db_path)
    if backend_kind == "composite":
        db_path_value = _str_or_none(cfg, "db_path", config_path)
        db_path = _resolve_db_path(db_path_value, config_path)
        logger.info(
            "store backend: composite (local db_path=%s, fallback bus_url=%s)",
            db_path, bus_url,
        )
        return CompositeArtifactBackend(
            local=LocalArtifactStore(db_path),
            fallback=BusBackedArtifactStore(bus_url),
        )
    if backend_kind != "bus":
        logger.warning(
            "unknown artifacts.backend=%r in %s — falling back to 'bus'",
            backend_kind, config_path,
        )
    logger.info("store backend: bus (bus_url=%s)", bus_url)
    return BusBackedArtifactStore(bus_url)


def _str_or_none(cfg: dict[str, Any], key: str, config_path: str) -> Optional[str]:
    """Return the YAML-decoded ``cfg[key]`` if it's a string, else None.

    YAML can decode ``backend: 1`` as an int and ``backend: ~`` as
    None; the previous code went straight to ``.strip().lower()``
    on the result and crashed at startup on either. Now we
    log-and-default on any non-string so the agent boots
    successfully and the operator sees the typo in the log.
    """
    value = cfg.get(key)
    if value is None:
        return None
    if isinstance(value, str):
        return value
    logger.warning(
        "invalid artifacts.%s=%r in %s — expected string; using default",
        key, value, config_path,
    )
    return None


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


def _parse_blob_config(section: Any, config_path: str) -> BlobConfig:
    if section is None:
        return BlobConfig()
    if not isinstance(section, dict):
        raise ValueError("blobs must be a mapping")
    directory = Path(config_path).resolve().parent if config_path else Path.cwd()

    def absolute(value: Any, key: str) -> Path:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"blobs.{key} paths must be nonempty strings")
        return (directory / Path(value).expanduser()).resolve()

    roots = section.get("allowed_roots", [])
    if not isinstance(roots, list):
        raise ValueError("blobs.allowed_roots must be a list")
    defaults = BlobConfig()
    toggled = section.get("url_fetch", defaults.url_fetch)
    if type(toggled) is not bool:
        raise ValueError("blobs.url_fetch must be a boolean")
    sizes = {key: section.get(key, getattr(defaults, key)) for key in ("max_bytes", "url_max_bytes")}
    for key, value in sizes.items():
        if type(value) is not int or not 1 <= value < 2**63:
            raise ValueError(f"blobs.{key} must be a positive byte count")
    cache = section.get("cache_dir")
    return BlobConfig(allowed_roots=tuple(absolute(root, "allowed_roots") for root in roots),
                      cache_dir=absolute(cache, "cache_dir") if cache is not None else None,
                      url_fetch=toggled, **sizes)


def _blob_skills() -> list[Skill]:
    string, obj = {"type": "string"}, {"type": "object"}
    required_string = {**string, "required": True}
    registration = {
        "project": required_string, "owner": required_string, "title": required_string, "kind": required_string,
        "source": obj, "sensitivity": {**string, "default": "private"}, "metadata": obj, "source_locator": string,
    }
    identifier = {"blob_id": required_string}
    selector = {"blob_id": string, "document_id": string}
    extraction = {
        **selector, "version_id": string, "extractor": required_string, "extractor_version": required_string,
    }
    specs = [
        ("blob_put", "Register an image or PDF. Path, URL and initial public sensitivity require a trusted origin.",
         {**registration, "path": string, "url": string, "content_b64": string}),
        ("blob_metadata", "Read blob media information, registrations and current extraction summaries.", identifier),
        ("blob_set_sensitivity", "Set blob registrations' sensitivity and record the reason (trusted origins only).",
         {**identifier, "sensitivity": {**required_string, "enum": ["public", "private"]},
          "reason": required_string, "project": string}),
        ("blob_locate", "Locate a blob by blob_id or document_id. Local paths and browser URLs require a trusted origin.",
         {**selector, "version_id": string}),
        ("blob_thumbnail", "Render one image or PDF page as a bounded JPEG.",
         {**identifier, "page": {"type": "integer", "default": 1}, "max_px": {"type": "integer", "default": 512}}),
        ("blob_search", "List matching registrations or search OCR head pages with FTS5.",
         {"query": string, "project": string, "kind": string, "sensitivity": string, "mime": string,
          "metadata": obj, "cursor": string, "limit": {"type": "integer", "default": 20},
          "fuzzy": {"type": "boolean", "default": False, "description": "Allow OCR substitutions in plain-text terms."}}),
        ("blob_link", "Register an additional document. Only a trusted origin may narrow blob sensitivity.",
         {**identifier, **registration}),
        ("blob_unlink", "Remove one registration and its unheld versions.", {"document_id": required_string}),
        ("blob_gc", "Report or collect orphaned blobs past their grace period.",
         {"dry_run": {"type": "boolean", "default": True}, "grace_seconds": {"type": "integer", "default": 604800}}),
        ("doc_publish_extraction", "Publish or accumulate OCR pages for one blob registration.",
         {**extraction, "model": required_string, "pages": {"type": "list", "required": True}}),
        ("doc_extraction_get", "Read previously published OCR pages for the extractor and version.",
         {**extraction, "pages": {"type": "list"},
          "include_review_corrections": {"type": "boolean", "default": True}}),
    ]
    return [Skill(name, description, args) for name, description, args in specs]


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
    """Bus-native store agent.

    Phase-1 scaffold (`fr_store_4ea7d48b`) plus Phase-2 reads
    (`fr_store_08c1c6b2`) plus Phase-3 viewer surface
    (`fr_store_d22556bb`). The read surface is backed by an
    :class:`ArtifactBackend`; today that's a thin HTTP wrapper
    around the bus REST routes, Phase 4 will swap in a local
    SQLite implementation that owns the data.
    """

    # Cold-start orientation surface (fr_khonliang-bus-lib_6a82732c).
    WELCOME = Welcome(
        role="artifact backend + viewer authority",
        mission=(
            "Owns artifact storage — metadata, content, "
            "hash-immutable records — and a browser-rendered viewer for "
            "ad-hoc inspection. Migrating from the bus's legacy artifact "
            "REST surface to local SQLite via a composite read fallback. "
            "Future backends (S3, GCS, network FS) plug into the "
            "ArtifactBackend ABC without consumer changes."
        ),
        not_responsible_for=[
            "FR / spec / milestone state (developer)",
            "corpus + knowledge store + concept graph (researcher)",
            "code review (reviewer)",
        ],
        entry_points=[
            WelcomeEntryPoint(
                skill="artifact_create",
                when_to_use="persist any payload (large diff, test output, JSON, markdown) — returns a stable artifact_id; requires a write-capable backend (artifacts.backend = local|composite)",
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
        config_dir = Path(self.config_path).resolve().parent if self.config_path else Path.cwd()
        self._distill_config_error = None
        try:
            self._distill_config = DistillConfig.from_section(config.get("distill"), config_dir)
        except ValueError as exc:
            self._distill_config = None
            self._distill_config_error = str(exc)
            logger.warning("invalid Store distill config: %s", exc)
        self._distill_wake = asyncio.Event()
        self._distill_stopping = False
        self._distill_task: asyncio.Task[None] | None = None
        self._backend: ArtifactBackend = _build_backend(
            config_path=self.config_path,
            bus_url=self.bus_url,
            config=config,
        )
        viewer_cfg = config.get("viewer") if isinstance(config.get("viewer"), dict) else {}
        viewer_host = viewer_cfg.get("host")
        if viewer_host is not None and not isinstance(viewer_host, str):
            logger.warning(
                "invalid viewer.host in %s — expected string; using loopback",
                self.config_path,
            )
            viewer_host = None
        self._viewer_host: Optional[str] = viewer_host
        reviewer = viewer_cfg.get("reviewer")
        self._reviewer = reviewer.strip() if isinstance(reviewer, str) and len(reviewer) <= 160 else ""
        if reviewer is not None and not self._reviewer:
            logger.warning("viewer.reviewer must be a nonempty name (at most 160 characters); review viewer disabled")
        self._review_server: ViewerServer | None = None
        self._review_delivery: Delivery | None = None
        self._review_task: asyncio.Task[None] | None = None
        try:
            blob_config = _parse_blob_config(config.get("blobs"), self.config_path)
        except (OSError, ValueError) as exc:
            logger.warning("invalid Store blob config in %s: %s", self.config_path, exc)
            blob_config = BlobConfig()
        self._blobs = BlobStore(blob_config)
        set_artifact_visibility(self._viewer_artifacts_are_public)
        set_blob_provider(self._provide_blob, public_only=lambda blob_id: self._provide_blob(blob_id, allow_private=False))

    def set_backend(self, backend: ArtifactBackend) -> ArtifactBackend:
        """Override the backend (tests + future Phase-4 swap).

        Returns the previous backend so callers that own its
        lifecycle can close it themselves. We don't auto-close
        because (a) tests pass in fakes that have no close()
        anyway, and (b) doing it for the caller would force this
        method to be async and would tangle test setup (the test
        harness installs the backend before the event loop starts).
        """
        previous = self._backend
        self._backend = backend
        return previous

    async def start(self) -> None:
        if self._local_authority() is not None:
            cleanup = await self._blob_call(self._blobs.cleanup_startup, {}, manages_connection=True)
            if "error" in cleanup:
                logger.warning("Store could not clean up stale blob staging files")
            if self._maintenance_interval:
                self._maintenance_stop.clear()
                self._maintenance_task = asyncio.create_task(self._scheduled_maintenance())
        try:
            self._kick_distill_worker()
            self._start_review_delivery()
            await super().start()
        finally:
            await self._stop_review()
            await self._stop_distill_worker()
            await self._stop_maintenance()

    def _kick_distill_worker(self) -> None:
        local = self._local_authority()
        if self._distill_stopping or local is None or self._distill_config is None:
            return
        self._distill_wake.set()
        if self._distill_task is None or self._distill_task.done():
            self._distill_task = asyncio.create_task(self._distill_worker(local, self._distill_config), context=Context())

    async def _distill_worker(self, local: LocalArtifactStore, config: DistillConfig) -> None:
        while not self._distill_stopping:
            self._distill_wake.clear()
            item = {}
            try:
                item = await local.distill_job_next()
                if "error" in item:
                    logger.warning("could not read pending distill jobs: %s", item["error"]["message"])
                    return
                if self._distill_stopping:
                    return
                if "request" not in item:
                    try:
                        await asyncio.wait_for(self._distill_wake.wait(), item.get("retry_in"))
                    except TimeoutError:
                        pass
                    continue
                result = await local.distill_typed(
                    config, item["request"], queue="batch", allow_private=item["allow_private"],
                )
                saved = await local.distill_job_finish(item, result)
            except Exception as exc:  # noqa: BLE001
                # An unexpected error must not strand a known item or surface model data in logs.
                logger.error("unexpected typed distill worker error: %s", type(exc).__name__)
                if "request" not in item:
                    return
                try:
                    saved = await local.distill_job_finish(
                        item, artifact_error("internal", "unexpected typed distill worker error"),
                    )
                except Exception as save_exc:  # noqa: BLE001
                    logger.error("could not record typed distill worker error: %s", type(save_exc).__name__)
                    return
            if "error" in saved:
                logger.warning("could not record distill job progress: %s", saved["error"]["message"])
                return

    async def _stop_distill_worker(self) -> None:
        self._distill_stopping = True
        self._distill_wake.set()
        if self._distill_task is not None:
            # Finish the current item before the Store connection is closed.
            await self._distill_task
            self._distill_task = None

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
            report = await self._maintain(action, not policy.enforce)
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
        """Tear down: close the artifact backend before disconnecting.

        ``BaseAgent.shutdown`` closes the WebSocket and the
        internal httpx client; the artifact backend has its own
        httpx client (the one that talks to the bus REST surface)
        which we own and must close too — otherwise process exit
        emits "unclosed client" warnings. ``ArtifactBackend.close``
        is part of the ABC contract (default no-op for stateless
        backends), so we can call it directly without dynamic
        lookup or shape guessing.
        """
        await self._stop_review()
        await self._stop_distill_worker()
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
            *_blob_skills(),
            Skill("review_publish", "Push review items into the Store queue as an owner.",
                  {"items": {"type": "array", "required": True}}),
            Skill("review_list", "List review items with confidence-band counts, least confident first.",
                  {"owner_agent": {"type": "string"}, "kind": {"type": "string"}, "band": {"type": "string"},
                   "status": {"type": "string"}, "offset": {"type": "integer", "default": 0},
                   "include_text": {"type": "boolean", "default": False, "description": "Include OCR page text."}}),
            Skill("review_history", "Read recorded review verdicts and delivery status.",
                  {"item_id": {"type": "string"}, "reviewer": {"type": "string"},
                   "offset": {"type": "integer", "default": 0}}),
            Skill("review_open", "Open the loopback-only reviewer queue for the configured reviewer.", {}),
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
                    "query": {"type": "string", "description": "FTS5 expression, or plain text with fuzzy (indexed mode)."},
                    "fuzzy": {"type": "boolean", "default": False, "description": "Allow OCR substitutions (indexed mode)."},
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
                "content, duplicate id). Only works against a "
                "write-capable backend — the default bus-backed "
                "backend is read-only and rejects with a clear "
                "error envelope. Document publication also returns document_id, "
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
                        # Legacy explicit IDs remain supported until cutover.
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
                "Persist or reuse a brief artifact digest or an evidence-verified typed record.",
                {"id": {"type": "string", "description": "Required when profile is absent, null, or brief."},
                 **_distill_parameters(4000), **_typed_distill_parameters(),
                 "profile": {"default": "brief", "description": "A profile name, auto, brief, or null (brief)."}},
            ),
            Skill(
                "artifact_distill_many",
                "Persist a bounded handoff digest of several Store artifacts in the supplied order.",
                {"ids": {"type": "array", "required": True}, **_distill_parameters(8000)},
            ),
            Skill(
                "distill_many",
                "Queue a persisted typed-distill job for artifact IDs, extracted pages, or project document search hits.",
                {**_typed_distill_parameters(), "profile": {"type": "string", "required": True},
                 "ids": {"type": "array"}, "query": {"type": "string"}, "project": {"type": "string"}},
            ),
            Skill(
                "distill_status",
                "Read progress, artifact IDs and per-item errors for a typed-distill job.",
                {"job_id": {"type": "string", "required": True}},
            ),
            Skill(
                "distill_search",
                "Find verified distill fields by path, text, profile or project; range filters require a field path.",
                {"query": {"type": "string"}, "field": {"type": "string"}, "value": {"type": "string"},
                 "profile": {"type": "string"}, "project": {"type": "string"},
                 "min": {"type": "number", "description": "Inclusive numeric lower bound."},
                 "max": {"type": "number", "description": "Inclusive numeric upper bound."},
                 "from": {"type": "string", "description": "Inclusive ISO date lower bound (YYYY[-MM[-DD]])."},
                 "to": {"type": "string", "description": "Inclusive ISO date upper bound (YYYY[-MM[-DD]])."},
                 "limit": {"type": "integer", "default": 20}},
            ),
            Skill(
                "store_maintenance",
                "Report or sweep lifecycle candidates, or backfill OCR bindings for existing registrations. Defaults to dry run.",
                {
                    "action": {"type": "string", "enum": ["report", "sweep", "backfill_registration_extractions"],
                               "default": "report"},
                    "dry_run": {"type": "boolean", "default": True},
                },
            ),
            Skill(
                "artifact_migrate_from_bus",
                "Copy artifacts from the bus's REST surface into "
                "the local SQLite store, preserving artifact ids "
                "so callers see the same id under both backends. "
                "Returns {copied, skipped, errors, scanned, "
                "dry_run}, plus an 'error' key if the bus list "
                "request itself fails. Idempotent: ids already "
                "present locally count as 'skipped'. Requires "
                "backend=composite with a LocalArtifactStore "
                "write target. The fallback (read source) is any "
                "ArtifactBackend that implements the ABC; "
                "production wires BusBackedArtifactStore. The "
                "bus list endpoint does not "
                "expose a paging cursor today, so this skill "
                "migrates at most 'limit' artifacts (capped at "
                "100) per call. Larger corpora are gated on the "
                "bus-side cursor work (Phase 4c follow-up). "
                "dry_run logs what would happen without writing.",
                {
                    "limit": {
                        "type": "integer", "default": 100,
                        "description": (
                            "Page size for the bus list call; "
                            "capped at 100 by the bus."
                        ),
                    },
                    "dry_run": {"type": "boolean", "default": False},
                },
                since="0.6.0",
            ),
            Skill(
                "display",
                "Open (or reuse) the in-process viewer from a trusted origin and register "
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

    def _start_review_delivery(self) -> Delivery | None:
        local = self._local_authority()
        if local is not None and self._review_task is None:
            delivery = Delivery(Ledger(lambda: self._blob_connection(local)), self.request)
            self._review_task = asyncio.create_task(delivery.run(), context=Context())
            self._review_delivery = delivery
        return self._review_delivery

    async def _stop_review(self) -> None:
        server, self._review_server = self._review_server, None
        if server is not None:
            await asyncio.to_thread(server.shutdown)
        task, self._review_task = self._review_task, None
        self._review_delivery = None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    @handler("review_publish")
    async def handle_review_publish(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "publishing review items requires a trusted origin")
        local = self._local_authority()
        if local is None:
            return artifact_error("unavailable", "review requires a local Store backend")

        def publish():
            ledger = Ledger(lambda: self._blob_connection(local))
            try:
                return {"items": ledger.publish(args.get("items"))}
            except Stale as exc:
                return {**artifact_error("stale", str(exc)), "current": exc.current}

        return await local._run_authority(publish)

    @handler("review_list")
    async def handle_review_list(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return artifact_error("unavailable", "review requires a local Store backend")

        def read():
            ledger = Ledger(lambda: self._blob_connection(local))
            filters = {key: _optional_string(args, key) or "" for key in ("owner_agent", "kind", "status")}
            return ledger.queue(**filters, band_name=_optional_string(args, "band") or "",
                                offset=_int_arg(args, "offset", 0),
                                include_text=args.get("include_text", False), byte_limit=RESPONSE_LIMIT,
                                allow_private=origin_is_trusted())

        return await local._run_authority(read)

    @handler("review_history")
    async def handle_review_history(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return artifact_error("unavailable", "review requires a local Store backend")

        def read():
            ledger = Ledger(lambda: self._blob_connection(local))
            return ledger.history(item_id=_optional_string(args, "item_id") or "",
                                  reviewer=_optional_string(args, "reviewer") or "",
                                  offset=_int_arg(args, "offset", 0),
                                  allow_private=origin_is_trusted(), byte_limit=RESPONSE_LIMIT)

        return await local._run_authority(read)

    @handler("review_open")
    async def handle_review_open(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "opening the review site requires a trusted origin")
        local = self._local_authority()
        if local is None or not self._reviewer:
            return artifact_error("unavailable", "review requires a local backend and viewer.reviewer")
        if self._review_server is None:
            delivery = self._start_review_delivery()
            assert delivery is not None
            loop = asyncio.get_running_loop()

            def artifact(artifact_id):
                future = asyncio.run_coroutine_threadsafe(self._fetch_for_viewer(artifact_id), loop)
                try:
                    content_type, body, _ = future.result(timeout=4)
                    return content_type, body
                except (OSError, RuntimeError, ValueError):
                    future.cancel()
                    return None

            site = ReviewSite(delivery.ledger, self._reviewer,
                              wake=lambda: loop.call_soon_threadsafe(delivery.wake.set), get_artifact=artifact)
            try:
                server = ViewerServer(host="127.0.0.1", port=0, registry=SessionRegistry(), review=site)
            except OSError:
                return artifact_error("unavailable", "could not bind the loopback review viewer")
            server.start()
            self._review_server = server
        return {"url": self._review_server.access_url("/review")}

    # -- artifact read skills ---------------------------------------------
    async def _with_sensitivity(self, result, redact):
        if origin_is_trusted():
            return result
        local = self._local_authority()
        if local is None:
            return redact(result, None)

        def run():
            with self._blob_connection(local) as conn:
                return redact(result, Sensitivity(conn))

        return await local._run_authority(run)

    async def _artifact_read(self, operation, artifact_id, **args):
        result = await operation(artifact_id, **args)
        if "error" in result:
            return skill_artifact_result(result)

        def redact(result, policy):
            meta = result.get("artifact", result)
            if not artifact_is_private(meta, policy):
                return result
            if "artifact" not in result:
                return private_artifact(meta)
            return {"artifact": private_artifact(meta), "text": None, **PRIVATE}

        return await self._with_sensitivity(result, redact)


    @handler("artifact_list")
    async def handle_artifact_list(self, args: dict[str, Any]) -> dict[str, Any]:
        try:
            limit = _int_arg(args, "limit", 20)
            metadata_filter = _parse_metadata_filter(args.get("metadata"))
            since = parse_timestamp(args.get("since"))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        omit_private = bool(metadata_filter) and not origin_is_trusted()
        items = await self._backend.list(
            session_id=str(args.get("session_id") or ""),
            kind=str(args.get("kind") or ""),
            producer=str(args.get("producer") or ""),
            limit=limit,
            metadata=metadata_filter,
            since=since,
            **({"allow_private": False} if omit_private else {}),
        )
        # Pass error envelopes through verbatim — wrapping them as
        # {"artifacts": {"error": ...}} would let a callsite that
        # only checks for the top-level "error" key happily render
        # an "outage" envelope as a (corrupted) artifact list.
        if isinstance(items, dict) and "error" in items:
            return skill_artifact_result(items)
        def redact(result, policy):
            visible = []
            for item in result["artifacts"]:
                if artifact_is_private(item, policy):
                    if not omit_private:
                        visible.append(private_artifact(item))
                else:
                    visible.append(item)
            return {"artifacts": visible}

        return await self._with_sensitivity({"artifacts": items}, redact)

    @handler("artifact_metadata")
    async def handle_artifact_metadata(self, args: dict[str, Any]) -> dict[str, Any]:
        artifact_id = _required_id(args)
        if not artifact_id:
            return artifact_error("invalid", "id is required")
        return await self._artifact_read(self._backend.metadata, artifact_id)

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
        return await self._artifact_read(self._backend.get, artifact_id, offset=offset, max_chars=max_chars)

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
        return await self._artifact_read(self._backend.head, artifact_id, lines=lines, max_chars=max_chars)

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
        return await self._artifact_read(self._backend.tail, artifact_id, lines=lines, max_chars=max_chars)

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
        if not origin_is_trusted():
            metadata = await self._backend.metadata(artifact_id)
            if "error" in metadata:
                return skill_artifact_result(metadata)

            def redact(result, policy):
                artifact = result.get("artifact", result)
                if artifact_is_private(artifact, policy):
                    return {"artifact": private_artifact(artifact), "text": None, **PRIVATE}
                return {}

            gated = await self._with_sensitivity(metadata, redact)
            if gated:
                return gated
        return await self._artifact_read(
            self._backend.grep, artifact_id,
            pattern=pattern,
            context_lines=context_lines,
            max_matches=max_matches,
            max_chars=max_chars,
        )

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
        return await self._artifact_read(self._backend.excerpt, artifact_id, start_line=start, end_line=end,
                                         max_chars=max_chars)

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
            local = self._local_authority()
            if local is None:
                raise DocumentResponseError("unavailable", "indexed documents require local Store")
            storage = _document_storage()
            identifiers = {key: _optional_string(args, key) or None for key in ("project", "document_id")}
            if indexed_search:
                query = _required_string(args, "query")
                limit = _int_arg(args, "limit", 10)
                fuzzy = args.get("fuzzy", False)
            else:
                identifiers.update({key: _optional_string(args, key) for key in (
                    "version_id", "body_hash", "cursor",
                )})

            def read() -> dict[str, Any]:
                with local._lock:
                    conn = local._connect()
                    try:
                        allow_private = origin_is_trusted()
                        if indexed_search:
                            return search(conn, query, limit=limit, budget=budget, fuzzy=fuzzy,
                                          allow_private=allow_private, **identifiers)
                        return retrieve(
                            conn, mode=mode, budget=budget, allow_private=allow_private,
                            path=args.get("path"), anchor=args.get("anchor"), **identifiers,
                        )
                    except (DocumentResponseError, storage.DocumentError) as exc:
                        raise _AuthorityError(exc.code, str(exc)) from exc

            result = await local._run_authority(read)
            if "error" in result and wire_size(result) > budget:
                error = result["error"]
                return error_response(error["code"], error.get("message", ""), budget)
            return result
        except DocumentResponseError as exc:
            return error_response(exc.code, str(exc), budget)
        except ValueError as exc:
            return error_response("invalid", str(exc), budget)

    @staticmethod
    @contextmanager
    def _blob_connection(local: LocalArtifactStore):
        with local._lock:
            yield local._connect()

    def _provide_blob(self, blob_id: str, *, allow_private: bool = True) -> tuple[Path, str, str] | None:
        local = self._local_authority()
        if local is None:
            return None
        try:
            path, _, _, mime, sensitivity = self._blobs.materialize(
                lambda: self._blob_connection(local), blob_id, allow_private=allow_private,
            )
        except (DocumentInvalid, DocumentNotFound):
            return None
        except sqlite3.Error as exc:
            raise DocumentUnavailable("cannot read blob catalog") from exc
        return path, mime, sensitivity

    async def _blob_call(self, operation, args: dict[str, Any], *, manages_connection: bool = False) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return artifact_error("unavailable", "binary blobs require local Store")

        def run() -> dict[str, Any]:
            try:
                if manages_connection:
                    return operation(lambda: self._blob_connection(local), **args)
                with self._blob_connection(local) as conn:
                    return operation(conn, **args)
            except (DocumentError, DocumentResponseError) as exc:
                raise _AuthorityError(exc.code, str(exc)) from exc
            except OSError as exc:
                raise _AuthorityError("unavailable", "local blob storage error") from exc

        return await local._run_authority(run)

    @handler("blob_put")
    async def handle_blob_put(self, args: dict[str, Any]) -> dict[str, Any]:
        trusted = origin_is_trusted()
        if not trusted and (args.get("path") is not None or args.get("url") is not None):
            return artifact_error("forbidden", "putting a blob by path or URL requires a trusted origin")
        return await self._blob_call(self._blobs.put, {**args, "allow_private": trusted}, manages_connection=True)

    @handler("blob_set_sensitivity")
    async def handle_blob_set_sensitivity(self, args: dict[str, Any]) -> dict[str, Any]:
        request = current_request()
        if request is None or not origin_is_trusted(request.origin):
            return artifact_error("forbidden", "changing blob sensitivity requires a trusted origin")
        return await self._blob_call(self._blobs.set_sensitivity, {
            **args, "principal": request.principal, "origin": request.origin,
        })

    @handler("blob_metadata")
    async def handle_blob_metadata(self, args: dict[str, Any]) -> dict[str, Any]:
        return await self._blob_call(self._blobs.metadata, {**args, "allow_private": origin_is_trusted()})

    @handler("blob_locate")
    async def handle_blob_locate(self, args: dict[str, Any]) -> dict[str, Any]:
        trusted = origin_is_trusted()
        result = await self._blob_call(self._blobs.locate, {**args, "allow_private": trusted},
                                       manages_connection=True)
        if trusted and "error" not in result:
            try:
                result["url"] = await asyncio.to_thread(blob_url, result["blob_id"])
            except (OSError, RuntimeError):
                return artifact_error("unavailable", "cannot start blob viewer")
        return result

    @handler("blob_thumbnail")
    async def handle_blob_thumbnail(self, args: dict[str, Any]) -> dict[str, Any]:
        return await self._blob_call(self._blobs.thumbnail, {**args, "allow_private": origin_is_trusted()},
                                      manages_connection=True)

    @handler("blob_search")
    async def handle_blob_search(self, args: dict[str, Any]) -> dict[str, Any]:
        return await self._blob_call(search_blobs, {**args, "allow_private": origin_is_trusted()})

    @handler("blob_link")
    async def handle_blob_link(self, args: dict[str, Any]) -> dict[str, Any]:
        return await self._blob_call(self._blobs.link, {**args, "allow_private": origin_is_trusted()})

    @handler("blob_unlink")
    async def handle_blob_unlink(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "unlinking blobs requires a trusted origin")
        return await self._blob_call(self._blobs.unlink, args)

    @handler("blob_gc")
    async def handle_blob_gc(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "blob garbage collection requires a trusted origin")
        return await self._blob_call(self._blobs.gc, args)

    @handler("doc_publish_extraction")
    async def handle_doc_publish_extraction(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "publishing document extractions requires a trusted origin")
        return await self._blob_call(self._blobs.publish, args)

    @handler("doc_extraction_get")
    async def handle_doc_extraction_get(self, args: dict[str, Any]) -> dict[str, Any]:
        return await self._blob_call(self._blobs.extraction, {**args, "allow_private": origin_is_trusted()})

    # -- artifact write skill ---------------------------------------------

    @handler("artifact_create")
    async def handle_artifact_create(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted() and any(args.get(key) is not None for key in (
            "id", "idempotency_key", "hold", "document",
        )):
            return artifact_error("forbidden", "artifact publication options require a trusted origin")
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
            options = {}
            media_type = "text/plain"
            if retry is not None or hold is not None or document is not None:
                local = self._local_authority()
                if local is None:
                    return _authority_unavailable()
                backend = local
                options["idempotency_key"] = retry
                options["hold"] = hold
                if document is not None:
                    options["on_create"], media_type = _document_create_callback(document, content)
                    options["idempotency_context"] = document
            else:
                backend = self._backend
            return skill_artifact_result(await backend.create(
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
                **options,
            ))
        except DocumentResponseError as exc:
            return artifact_error(exc.code, str(exc))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))
        except NotImplementedError as exc:
            return artifact_error("unavailable", str(exc))

    def _local_authority(self) -> LocalArtifactStore | None:
        backend = self._backend
        if isinstance(backend, CompositeArtifactBackend):
            backend = backend.local
        return backend if isinstance(backend, LocalArtifactStore) else None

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
        local = self._local_authority()
        return await local.import_rows(rows, dry_run=dry_run, nonce=nonce) if local else _authority_unavailable()

    @handler("artifact_reserve")
    async def handle_artifact_reserve(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "reserving artifacts requires a trusted origin")
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            return await local.reserve(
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
        if not origin_is_trusted():
            return artifact_error("forbidden", "committing artifacts requires a trusted origin")
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            return await local.commit(
                _required_string(args, "id"), _required_string(args, "content", allow_empty=True),
                title=_optional_string(args, "title"), metadata=args.get("metadata"),
                hold=args.get("hold"),
            )
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_hold")
    async def handle_artifact_hold(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "placing artifact holds requires a trusted origin")
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            return await local.hold(
                *(_required_string(args, key) for key in ("id", "holder", "reason")),
                lease_seconds=args.get("lease_seconds"),
            )
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_release")
    async def handle_artifact_release(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "releasing artifact holds requires a trusted origin")
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            return await local.release(_required_string(args, "id"), _required_string(args, "holder"))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_holds")
    async def handle_artifact_holds(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "reading artifact holds requires a trusted origin")
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            return await local.holds(_required_string(args, "id"))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("artifact_distill")
    async def handle_artifact_distill(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            profile = args.get("profile")
            if profile not in (None, "brief"):
                if self._distill_config is None:
                    return artifact_error("invalid", self._distill_config_error)
                return await self._distill_response(await local.distill_typed(
                    self._distill_config, args, allow_private=origin_is_trusted(),
                ))
            aid = _required_string(args, "id")
            if any(args.get(key) is not None for key in ("document_id", "blob_id", "version_id", "page", "pages", "model")):
                return artifact_error("invalid", "document, blob, page and model selectors require a typed profile")
            return await self._distill_response(await local.distill(
                aid, allow_private=origin_is_trusted(), **_distill_args(args, 4000),
            ))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("distill_many")
    async def handle_distill_many(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        if self._distill_config is None:
            return artifact_error("invalid", self._distill_config_error)
        job = await local.distill_job_create(self._distill_config, args, allow_private=origin_is_trusted())
        if "error" not in job:
            self._kick_distill_worker()
        return job

    @handler("distill_status")
    async def handle_distill_status(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        try:
            return await local.distill_job_status(_required_string(args, "job_id"), allow_private=origin_is_trusted())
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    @handler("distill_search")
    async def handle_distill_search(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        return await local.distill_search(args, allow_private=origin_is_trusted())

    @handler("artifact_distill_many")
    async def handle_artifact_distill_many(self, args: dict[str, Any]) -> dict[str, Any]:
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        ids = args.get("ids")
        if not isinstance(ids, list) or not ids or any(not isinstance(aid, str) or not aid for aid in ids):
            return artifact_error("invalid", "ids must be a nonempty array of artifact IDs")
        try:
            return await self._distill_response(await local.distill_many(
                ids, allow_private=origin_is_trusted(), **_distill_args(args, 8000),
            ))
        except ValueError as exc:
            return artifact_error("invalid", str(exc))

    async def _distill_response(self, result):
        if "error" in result:
            return result

        def redact(result, policy):
            if "distilled_artifact" in result:
                meta = result["distilled_artifact"]
                if policy.private(artifact_id=meta["id"]):
                    return {**private_view(result, keep=("source_artifact", "source_artifacts"), hide=("digest",)),
                            "distilled_artifact": private_artifact(meta)}
            elif policy.private(artifact_id=result.get("artifact_id")):
                return private_view(result, keep=("artifact_id", "cached"),
                                    hide=("digest", "record", "classification", "dropped_fields"))
            return result

        return await self._with_sensitivity(result, redact)

    @handler("store_maintenance")
    async def handle_store_maintenance(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "store maintenance requires a trusted origin")
        action = args.get("action", "report")
        dry_run = args.get("dry_run", True)
        if action not in ("report", "sweep", "backfill_registration_extractions"):
            return artifact_error("invalid", "action must be report, sweep, or backfill_registration_extractions")
        if type(dry_run) is not bool:
            return artifact_error("invalid", "dry_run must be a boolean")
        return await self._maintain(action, dry_run)

    async def _maintain(self, action: str, dry_run: bool) -> dict[str, Any]:
        if action == "backfill_registration_extractions":
            return await self._blob_call(self._blobs.backfill_registration_extractions, {"dry_run": dry_run},
                                         manages_connection=True)
        policy = self._lifecycle_policy
        if policy is None:
            return artifact_error("unavailable", "invalid Store lifecycle configuration")
        local = self._local_authority()
        if local is None:
            return _authority_unavailable()
        return await local.maintenance(policy, action, dry_run)

    # -- artifact migration ----------------------------------------------

    @handler("artifact_migrate_from_bus")
    async def handle_artifact_migrate_from_bus(
        self, args: dict[str, Any]
    ) -> dict[str, Any]:
        """Copy bus-resident artifacts into the local SQLite store.

        Reads the bus's ``/v1/artifacts`` paginated list via a
        :class:`BusBackedArtifactStore` (the existing bus REST
        surface), pulls each artifact's content with
        ``backend.get(id, max_chars=large)``, then calls
        ``LocalArtifactStore.create(artifact_id=...)`` so ids are
        preserved. This legacy path skips duplicate IDs without
        reconciliation; use operator-only ``artifact_import`` for
        byte-complete, verified migration.

        Single-page migration. The bus's list endpoint takes no
        cursor, so this skill processes only the first ``limit``
        rows (capped at the bus's ``MAX_LIST_LIMIT=100``) per
        call. Real cursor support is a Phase 4c follow-up; until
        then operators with corpora larger than 100 artifacts
        re-run after each call's rows have been migrated and
        will appear in subsequent ``list()`` results from
        further down the queue (this assumes deletion / TTL
        eviction surfaces older rows; otherwise migration of
        the long tail is gated on the bus-side cursor work).

        Requires the agent to have a write-capable local
        backend AND a bus fallback — i.e. ``backend=composite``.
        """
        if not origin_is_trusted():
            return artifact_error("forbidden", "migrating artifacts requires a trusted origin")
        try:
            limit = _int_arg(args, "limit", 100)
            dry_run = _bool_arg(args, "dry_run", False)
        except ValueError as exc:
            return {"error": str(exc)}
        # Cap at MAX_LIST_LIMIT (the bus's REST clamp; the
        # local store enforces the same value) — asking for
        # more wastes a round trip. Allow 0 as an explicit
        # no-op (e.g. a connectivity / configuration smoke
        # test that returns the standard response shape with
        # zero counts).
        if limit < 0:
            limit = 0
        if limit > MAX_LIST_LIMIT:
            limit = MAX_LIST_LIMIT

        # Validate endpoints BEFORE the ``limit==0`` no-op
        # short-circuit so a misconfigured backend doesn't get a
        # false-positive "all good" response. ``limit=0`` is meant
        # to be a "config + plumbing wired correctly?" smoke test;
        # silently reporting success when the backend has nothing
        # to migrate to/from would defeat that.
        local_target, fallback_source = _migration_endpoints(self._backend)
        if local_target is None:
            # Maintain the standard response shape on
            # misconfiguration paths so callers can rely on
            # consistent keys regardless of whether the run
            # succeeded, partially failed, or never started.
            # Name the detected backend type so operators see
            # the exact mismatch — a composite wired with a
            # custom local half is functionally distinct from a
            # plain bus backend, and "read-only" alone hid that.
            backend_type = type(self._backend).__name__
            return {
                "copied": 0, "skipped": 0,
                "errors": [], "scanned": 0,
                "dry_run": dry_run,
                "error": (
                    "artifact_migrate_from_bus requires "
                    "backend=composite with a LocalArtifactStore "
                    f"local half; current backend is {backend_type}"
                ),
            }
        if fallback_source is None:
            # Operator wants to migrate but didn't wire a fallback —
            # nothing to copy from. Surface the misconfiguration
            # explicitly rather than silently reporting 0 copied.
            return {
                "copied": 0, "skipped": 0,
                "errors": [], "scanned": 0,
                "dry_run": dry_run,
                "error": (
                    "no bus fallback configured; set backend=composite "
                    "to enable migration"
                ),
            }

        # Endpoints validated; ``limit=0`` is now the "config
        # confirmed, no actual migration requested" success path.
        if limit == 0:
            return {
                "copied": 0, "skipped": 0,
                "errors": [], "scanned": 0,
                "dry_run": dry_run,
            }

        copied = 0
        skipped = 0
        errors: list[dict[str, Any]] = []
        scanned = 0

        # The bus's list endpoint accepts a ``limit`` but no
        # cursor / before_id, so calling it twice with the same
        # filter args returns the same first ``limit`` rows. A
        # naive paging loop would spin forever (after the first
        # page every subsequent page is "all already seen") or
        # exit after one page either way — we just call once and
        # honestly limit the migration to the first ``limit``
        # rows. Operators with larger corpora re-run via filter
        # variants once the bus's list surface grows a cursor
        # (Phase 4c follow-up).
        page = await fallback_source.list(limit=limit)
        if isinstance(page, dict):
            # Include ``dry_run`` here too so callers see a
            # consistent response shape on every code path,
            # not just the success branch.
            return {
                "copied": copied, "skipped": skipped,
                "errors": errors, "scanned": scanned,
                "dry_run": dry_run,
                "error": page.get("error", "bus list failed"),
            }
        for meta in page:
            if not isinstance(meta, dict):
                continue
            raw_id = str(meta.get("id") or "")
            # Strip whitespace to match the normalization done in
            # ``_required_id`` / ``handle_artifact_create``;
            # otherwise a whitespace-suffixed id round-trips into
            # local SQLite with the suffix and never matches a
            # subsequent ``art_xyz`` read.
            aid = raw_id.strip()
            scanned += 1
            outcome = await _migrate_one(
                aid=aid, meta=meta,
                source=fallback_source,
                target=local_target,
                dry_run=dry_run,
            )
            if outcome == "copied":
                copied += 1
            elif outcome == "skipped":
                skipped += 1
            else:
                # Preserve the pre-strip id (or a sentinel) in
                # error reports so an operator can grep the bus
                # corpus for the offending row. Three cases:
                # truly missing → ``<missing>``; a
                # whitespace-only id (which strips to empty) →
                # ``<whitespace-only id: '...'>`` so the
                # original whitespace is visible; otherwise the
                # raw id passes through.
                if raw_id == "":
                    reported_id = "<missing>"
                elif raw_id.strip() == "":
                    reported_id = f"<whitespace-only id: {raw_id!r}>"
                else:
                    reported_id = raw_id
                errors.append({"id": reported_id, "error": outcome})

        return {
            "copied": copied,
            "skipped": skipped,
            "errors": errors,
            "scanned": scanned,
            "dry_run": dry_run,
        }

    # -- display ----------------------------------------------------------

    @handler("display")
    async def handle_display(self, args: dict[str, Any]) -> dict[str, Any]:
        if not origin_is_trusted():
            return artifact_error("forbidden", "display requires a trusted origin")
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
        # plumbing. Fetches run concurrently with a small
        # concurrency cap so a 50-artifact display doesn't pay
        # 50 * round_trip_time of latency, and the bus doesn't
        # take a thundering-herd burst either.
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
                lambda: viewer_display(prepared, layout=layout, host=self._viewer_host),
            )
        except Exception as exc:  # noqa: BLE001
            return {"error": f"viewer display failed: {exc}"}
        return result

    def _viewer_artifacts_are_public(self, tabs: tuple[Tab, ...]) -> bool:
        def public(policy=None):
            return not any(artifact_is_private({"id": tab.artifact.id, "metadata": tab.metadata}, policy)
                           for tab in tabs)

        local = self._local_authority()
        if local is None:
            return public()
        try:
            with self._blob_connection(local) as conn:
                return public(Sensitivity(conn))
        except sqlite3.Error:
            return False

    async def _fetch_for_viewer(
        self, artifact_id: str
    ) -> Tuple[str, bytes, dict[str, Any]]:
        """Resolve an artifact for the renderer via the backend.

        Goes through ``self._backend`` directly rather than
        round-tripping through the bus — the viewer runs inside
        the store agent process, so an in-process call is the
        correct path. Phase 4 swaps ``self._backend`` for a local
        SQLite implementation without touching this method.
        """
        # Cap the body at :data:`_VIEWER_FETCH_CAP_CHARS`. Sized so
        # any artifact under ~2 MiB renders in full; larger
        # artifacts are truncated at the cap (the renderer
        # pipeline holds bytes-in-memory, so unbounded fetches
        # would let a single huge artifact dominate the viewer's
        # process memory).
        payload = await self._backend.get(
            artifact_id,
            offset=0,
            max_chars=_VIEWER_FETCH_CAP_CHARS,
        )
        if not isinstance(payload, dict):
            raise RuntimeError(
                f"backend.get returned non-dict: {type(payload).__name__}"
            )
        if "error" in payload:
            raise RuntimeError(payload["error"])
        body_text = payload.get("text") or payload.get("body") or ""
        body = (
            body_text.encode("utf-8")
            if isinstance(body_text, str)
            else bytes(body_text)
        )
        meta = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
        artifact = payload.get("artifact")
        artifact_metadata = artifact.get("metadata") if isinstance(artifact, dict) else None
        if isinstance(artifact_metadata, dict):
            meta = {**meta, **{key: artifact_metadata[key]
                               for key in ("sensitivity", "source_blob", "document_id", "version_id")
                               if key in artifact_metadata}}
        if isinstance(artifact, dict) and artifact.get("source_artifacts"):
            meta = {**meta, "source_artifacts": artifact["source_artifacts"]}
        content_type = (
            meta.get("content_type")
            or payload.get("content_type")
            or "text/plain"
        )
        return content_type, body, dict(meta)


def _migration_endpoints(
    backend: ArtifactBackend,
) -> Tuple[Optional[ArtifactBackend], Optional[ArtifactBackend]]:
    """Pick out (local_target, fallback_source) from the live backend.

    Migration only works when the write target is a
    :class:`LocalArtifactStore`: ``_migrate_one``'s
    duplicate-detection path checks for ``LocalArtifactStore``'s
    specific ``"duplicate artifact id"`` envelope, and a
    custom local half wouldn't increment the ``skipped`` count
    correctly. The fallback (read source) can be any
    ``ArtifactBackend`` that satisfies the ABC; tests use stub
    backends and production wires ``BusBackedArtifactStore``.

    For ``backend=composite`` the public ``local`` / ``fallback``
    accessors expose both halves so the migration doesn't depend
    on private attribute names. ``backend=local`` has no
    fallback (caller surfaces a clear error). ``backend=bus``
    has no local target — also a misconfiguration for
    migration.
    """
    if isinstance(backend, CompositeArtifactBackend):
        local = backend.local
        fallback = backend.fallback
        if isinstance(local, LocalArtifactStore):
            return local, fallback
        # Miswired composite (custom local half): the
        # duplicate-id envelope shape isn't guaranteed, so
        # decline rather than report misleading skip counts.
        return None, None
    if isinstance(backend, LocalArtifactStore):
        # Local-only — no fallback configured, so nothing to
        # migrate from. The handler returns a clear error so the
        # operator switches to backend=composite.
        return backend, None
    return None, None


# Cap for the per-artifact content fetch during migration. Sourced
# from :data:`store.local_store.HARD_MAX_CHARS` (which mirrors the
# bus's REST clamp) so changing the cap in one place propagates
# here too. The previous 11M ceiling was effectively dead — bus
# clamped the request to 20K anyway — but would have permitted
# very large transfers against a non-bus backend that honored
# ``max_chars`` directly. A fetch of an artifact larger than this
# cap returns ``truncated=True`` and ``_migrate_one`` records it
# as a per-artifact error rather than writing partial content.
# Phase 4c may revisit by switching migration to a streaming
# endpoint.
_MIGRATION_FETCH_CAP_CHARS = HARD_MAX_CHARS


def _bool_arg(args: dict[str, Any], name: str, default: bool = False) -> bool:
    """Coerce ``args[name]`` to bool with strict policy.

    Real ``bool`` values pass through unchanged. Common
    case-insensitive string forms are accepted because some bus
    clients route args through JSON or YAML and the human-typed
    shape varies:

    * truthy: ``"true"``, ``"1"``, ``"yes"``
    * falsy: ``"false"``, ``"0"``, ``"no"``, ``""`` (empty string
      maps to the default-falsy convention used elsewhere in
      this module)

    Anything else raises ``ValueError`` so the handler can
    return a clean envelope — silently treating ``"false"`` as
    truthy (the default ``bool(value)`` policy on non-empty
    strings) was the surprising behavior the previous version
    exhibited.
    """
    if name not in args:
        return default
    value = args[name]
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in ("true", "1", "yes"):
            return True
        if norm in ("false", "0", "no", ""):
            return False
    raise ValueError(f"{name} must be a boolean")


async def _migrate_one(
    *,
    aid: str,
    meta: dict[str, Any],
    source: ArtifactBackend,
    target: ArtifactBackend,
    dry_run: bool,
) -> str:
    """Copy a single artifact from source → target.

    Returns ``"copied"`` / ``"skipped"`` / ``"<error string>"``.
    Pre-flight validates required fields and skips ids already
    present locally so dry-run counts match what a real run
    would do.
    """
    if not aid:
        return "missing id"

    # Match ``handle_artifact_create``'s normalization so a
    # whitespace-only ``"   "`` from the bus side doesn't pass
    # validation and end up persisted locally.
    kind = str(meta.get("kind") or "").strip()
    title = str(meta.get("title") or "").strip()
    if not kind:
        return "create failed: kind is required"
    if not title:
        return "create failed: title is required"

    # Existence check up front: a duplicate-id row will be
    # skipped on the real run, so report it in dry-run too. The
    # metadata round-trip is cheap (no content) and keeps
    # ``copied`` / ``skipped`` aligned across modes. Only the
    # explicit ``"artifact not found"`` envelope falls through
    # to fetch — a different error (e.g. ``"local store error"``
    # from a sqlite failure) surfaces per-artifact so a real
    # local-side issue isn't masked by an attempted create.
    existing = await target.metadata(aid)
    if isinstance(existing, dict):
        if "error" not in existing:
            return "skipped"
        if existing.get("error") != "artifact not found":
            return f"metadata failed: {existing['error']}"

    body = await source.get(aid, offset=0, max_chars=_MIGRATION_FETCH_CAP_CHARS)
    if not isinstance(body, dict):
        # An ABC-conforming backend always returns a dict; a stub
        # or a custom backend that violates the contract would
        # otherwise crash at ``body.get(...)``. Surface as a
        # per-artifact error rather than letting it abort the
        # whole migration run.
        return f"fetch returned non-dict: {type(body).__name__}"
    if "error" in body:
        return f"fetch failed: {body['error']}"
    if body.get("truncated") is True:
        # Don't silently migrate partial content. The bus's REST
        # surface caps reads at HARD_MAX_CHARS=20000 today; this
        # cap could be raised in the future, but until then the
        # migration's content fetch must NOT be truncated. Surface
        # the truncation as a per-artifact error so the operator
        # knows which ids need a different transport.
        return "fetch truncated"
    text = body.get("text") or body.get("body") or ""
    if not isinstance(text, str):
        return "non-string content"
    if dry_run:
        return "copied"
    raw_sources = meta.get("source_artifacts")
    sources = (
        # Coerce every element to ``str`` to match
        # ``handle_artifact_create``'s normalization (avoids
        # persisting unexpected element types like ints).
        [str(s) for s in raw_sources]
        if isinstance(raw_sources, list)
        else []
    )
    raw_ttl = meta.get("ttl")
    # Match ``handle_artifact_create``'s normalization exactly:
    # ``str(raw or "").strip() or None``. Anything falsey
    # (including ``0`` / ``False`` / ``""`` / whitespace-only)
    # collapses to ``None`` so we don't persist invalid TTLs
    # like the literal string ``"0"`` or ``"False"`` that the
    # type system would read as "has TTL".
    ttl: Optional[str] = str(raw_ttl or "").strip() or None
    try:
        result = await target.create(
            kind=kind,
            title=title,
            content=text,
            producer=str(meta.get("producer") or ""),
            session_id=str(meta.get("session_id") or ""),
            trace_id=str(meta.get("trace_id") or ""),
            content_type=str(meta.get("content_type") or "text/plain"),
            metadata=meta.get("metadata") if isinstance(meta.get("metadata"), dict) else {},
            source_artifacts=sources,
            artifact_id=aid,
            ttl=ttl,
        )
    except NotImplementedError as exc:
        # ABC default raise (read-only backend) — should be
        # impossible from the composite path that selected
        # ``backend.local`` as the target, but a custom or
        # miswired backend could still hit this. Surface the
        # crash as a per-artifact error so the migration keeps
        # iterating instead of taking down the whole skill.
        return f"create failed: {exc}"
    if isinstance(result, dict) and "error" in result:
        error = result["error"]
        message = error.get("message", "") if isinstance(error, dict) else error
        if message == "duplicate artifact id":
            return "skipped"
        return f"create failed: {message}"
    return "copied"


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


def _authority_unavailable() -> dict[str, Any]:
    return artifact_error("unavailable", "artifact operation requires a local or composite Store backend")


def _typed_distill_parameters() -> dict[str, Any]:
    return {
        "document_id": {"type": "string"}, "version_id": {"type": "string"},
        "blob_id": {"type": "string"}, "pages": {"type": "array"}, "page": {"type": "integer"},
        "model": {"type": "string"},
    }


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
        result["cache"] = _bool_arg(args, "cache", False)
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
