"""Tests for StoreAgent using the bus-lib testing harness.

Covers registered skills, handler argument parsing, and the artifact viewer.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest
import pytest_asyncio
from khonliang_bus.testing import AgentTestHarness

from store.agent import StoreAgent, _parse_artifact_refs, _parse_metadata_filter
from store.artifacts import parse_timestamp
from store.viewer import ArtifactRef
from store.viewer import server as viewer_server


class StoreCallRecorder:
    """Test backend: returns canned values; records every call.

    Each method records ``(name, kwargs)`` into ``self.calls``;
    behavior knobs override individual responses (or raise to
    exercise error paths).
    """

    def __init__(self, response: Any = None) -> None:
        self.response = response
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.exc: Optional[BaseException] = None

    def _record(self, op: str, **kwargs: Any) -> Any:
        self.calls.append((op, kwargs))
        if self.exc is not None:
            raise self.exc
        return self.response

    async def list(self, **kwargs: Any) -> list[dict[str, Any]] | dict[str, Any]:
        return self._record("list", **kwargs)

    async def metadata(self, artifact_id: str) -> dict[str, Any]:
        return self._record("metadata", id=artifact_id)

    async def get(self, artifact_id: str, **kwargs: Any) -> dict[str, Any]:
        return self._record("get", id=artifact_id, **kwargs)

    async def head(self, artifact_id: str, **kwargs: Any) -> dict[str, Any]:
        return self._record("head", id=artifact_id, **kwargs)

    async def tail(self, artifact_id: str, **kwargs: Any) -> dict[str, Any]:
        return self._record("tail", id=artifact_id, **kwargs)

    async def grep(self, artifact_id: str, **kwargs: Any) -> dict[str, Any]:
        return self._record("grep", id=artifact_id, **kwargs)

    async def excerpt(self, artifact_id: str, **kwargs: Any) -> dict[str, Any]:
        return self._record("excerpt", id=artifact_id, **kwargs)

    async def create(self, **kwargs: Any) -> dict[str, Any]:
        return self._record("create", **kwargs)


@pytest_asyncio.fixture
async def harness(tmp_path):
    harness = AgentTestHarness(StoreAgent, config_path=str(tmp_path / "config.yaml"))
    try:
        yield harness
    finally:
        await harness.agent.shutdown()


@pytest.fixture
def backend(harness, monkeypatch):
    recorder = StoreCallRecorder()
    for name in ("list", "metadata", "get", "head", "tail", "grep", "excerpt", "create"):
        monkeypatch.setattr(harness.agent._backend, name, getattr(recorder, name))
    return recorder


@pytest.fixture(autouse=True)
def _reset_viewer():
    """Drop the cached viewer singleton between tests so each one
    binds its own port and observes its own session state.
    """
    viewer_server._reset_for_tests()
    yield
    viewer_server._reset_for_tests()


def test_agent_type_is_store(harness):
    assert harness.agent.agent_type == "store"


def test_agent_id_defaults_to_store_test(harness):
    assert harness.agent.agent_id == "store-test"


def test_advertises_display_skill(harness):
    reg = harness.registration
    assert reg.agent_type == "store"
    skill_names = {s["name"] for s in reg.skills}
    assert "display" in skill_names


def test_handler_skill_consistency(harness):
    """Set-symmetry between Skill registrations and @handler methods.

    Mirrors the developer-side regression guard. Adding a skill
    without a handler (or vice versa) fails loudly.
    """
    skill_names = harness.all_skill_names
    handler_names = harness.handler_names
    assert skill_names == handler_names, (
        f"skills − handlers = {sorted(skill_names - handler_names)}; "
        f"handlers − skills = {sorted(handler_names - skill_names)}"
    )


@pytest.mark.asyncio
async def test_health_check_is_dispatchable(harness):
    result = await harness.call("health_check", {})
    assert isinstance(result, dict)
    assert result.get("agent_type") == "store"


# -- _parse_artifact_refs -----------------------------------------------------


def test_parse_artifact_refs_accepts_json_string_list():
    refs = _parse_artifact_refs('["art_a", "art_b"]')
    assert refs == [ArtifactRef(id="art_a"), ArtifactRef(id="art_b")]


def test_parse_artifact_refs_accepts_json_object_list():
    refs = _parse_artifact_refs(
        '[{"id": "art_a", "view_hint": "left"}, "art_b"]'
    )
    assert refs == [
        ArtifactRef(id="art_a", view_hint="left"),
        ArtifactRef(id="art_b"),
    ]


def test_parse_artifact_refs_accepts_comma_string():
    refs = _parse_artifact_refs("art_a, art_b ,art_c")
    assert refs == [
        ArtifactRef(id="art_a"),
        ArtifactRef(id="art_b"),
        ArtifactRef(id="art_c"),
    ]


def test_parse_artifact_refs_accepts_python_list():
    refs = _parse_artifact_refs([{"id": "art_a"}, "art_b"])
    assert refs == [ArtifactRef(id="art_a"), ArtifactRef(id="art_b")]


def test_parse_artifact_refs_rejects_object_without_id():
    with pytest.raises(ValueError, match="missing 'id'"):
        _parse_artifact_refs([{"view_hint": "left"}])


# -- display handler ----------------------------------------------------------


@pytest.mark.asyncio
async def test_display_handler_returns_url_session_and_tab_ids(harness):
    created = await harness.call("artifact_create", {
        "kind": "note", "title": "Hello", "content": "# Hello\n\nbody",
        "content_type": "text/markdown",
    })
    result = await harness.call("display", {"artifacts": [created["id"]], "layout": "tabs"})
    assert "error" not in result
    assert result["session_id"]
    assert result["url"].endswith(f"/view/{result['session_id']}")
    assert len(result["tab_ids"]) == 1
    _, tabs = viewer_server._SERVER.registry.session_snapshot(result["session_id"])
    assert tabs[0].content_type == "text/markdown"
    assert tabs[0].body == b"# Hello\n\nbody"


@pytest.mark.asyncio
async def test_display_handler_rejects_unimplemented_layout(harness):
    """Only 'tabs' is implemented today. 'split' is reserved for a
    follow-up FR and must be rejected with a clear error rather
    than silently accepted.
    """
    for bad in ("split", "carousel"):
        result = await harness.call("display", {
            "artifacts": '["art_aaa"]',
            "layout": bad,
        })
        assert "error" in result, f"layout={bad!r} should be rejected"
        assert bad in result["error"]
        assert "only 'tabs' is" in result["error"]


@pytest.mark.asyncio
async def test_display_handler_requires_artifacts(harness):
    result = await harness.call("display", {})
    assert "error" in result
    assert "artifacts" in result["error"].lower()


@pytest.mark.asyncio
async def test_display_handler_records_inline_error_on_fetch_failure(harness, backend):
    backend.exc = RuntimeError("read failed")
    result = await harness.call("display", {
        "artifacts": '["art_aaa"]',
    })
    # The session should still be created — fetch failures become
    # inline error tabs so callers see partial success.
    assert "error" not in result
    assert result["tab_ids"]
    # And the rendered tab body should describe the failure.
    server = viewer_server._SERVER
    assert server is not None
    snap = server.registry.session_snapshot(result["session_id"])
    assert snap is not None
    _, tabs = snap
    only_tab = tabs[0]
    assert b"Failed to fetch artifact art_aaa" in only_tab.body
    assert only_tab.metadata.get("fetch_error") is True


@pytest.mark.asyncio
async def test_display_handler_inlines_error_on_missing_artifact(harness):
    result = await harness.call("display", {"artifacts": '["art_missing"]'})
    assert "error" not in result
    server = viewer_server._SERVER
    assert server is not None
    snap = server.registry.session_snapshot(result["session_id"])
    assert snap is not None
    _, tabs = snap
    only_tab = tabs[0]
    assert b"Failed to fetch artifact art_missing" in only_tab.body
    assert b"artifact not found" in only_tab.body


# -- artifact read skill registrations ----------------------------------------


def test_advertises_all_phase2_read_skills(harness):
    """All seven read skills + display + health_check live on the
    skill list; if a handler-vs-skill drift is introduced the
    set-symmetry test below also catches it.
    """
    skill_names = {s["name"] for s in harness.registration.skills}
    expected = {
        "artifact_list", "artifact_metadata", "artifact_get",
        "artifact_head", "artifact_tail", "artifact_grep",
        "artifact_excerpt", "display",
    }
    assert expected.issubset(skill_names)


# -- artifact_list ------------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_list_threads_filters(harness, backend):
    backend.response = [{"id": "art_a"}, {"id": "art_b"}]
    result = await harness.call("artifact_list", {
        "session_id": "s1", "kind": "tool_result", "producer": "dev", "limit": 5,
    })
    assert result == {"artifacts": [{"id": "art_a"}, {"id": "art_b"}]}
    assert backend.calls == [(
        "list",
        {
            "session_id": "s1", "kind": "tool_result", "producer": "dev",
            "limit": 5, "metadata": None, "since": None,
        },
    )]


@pytest.mark.asyncio
async def test_artifact_list_uses_defaults_when_args_missing(harness, backend):
    backend.response = []
    await harness.call("artifact_list", {})
    op, kwargs = backend.calls[0]
    assert op == "list"
    assert kwargs["limit"] == 20
    assert kwargs["session_id"] == ""


@pytest.mark.asyncio
async def test_artifact_list_returns_typed_sqlite_error(harness, tmp_path, monkeypatch):
    monkeypatch.setattr(harness.agent._backend, "_db_path", str(tmp_path))
    result = await harness.call("artifact_list", {})
    assert result == {"error": {"code": "unavailable", "message": "local store error"}}


@pytest.mark.asyncio
async def test_artifact_list_threads_metadata_and_since(harness, backend):
    """The handler parses metadata + since and threads them to the
    backend as a dict / epoch float."""
    backend.response = []
    await harness.call("artifact_list", {
        "kind": "reviewer_artifact_review",
        "metadata": {"fr_id": "fr_x"},
        "since": "2026-03-01T00:00:00Z",
    })
    op, kwargs = backend.calls[0]
    assert op == "list"
    assert kwargs["metadata"] == {"fr_id": "fr_x"}
    assert kwargs["since"] == pytest.approx(1772323200.0)


@pytest.mark.asyncio
async def test_artifact_list_accepts_json_encoded_metadata(harness, backend):
    """A bus client passing metadata as a JSON string still parses."""
    backend.response = []
    await harness.call("artifact_list", {"metadata": '{"fr_id": "fr_x"}'})
    _, kwargs = backend.calls[0]
    assert kwargs["metadata"] == {"fr_id": "fr_x"}


@pytest.mark.asyncio
async def test_artifact_list_rejects_non_scalar_metadata_value(harness, backend):
    """Nested/array metadata values return a structured error, not
    a crash, and don't reach the backend."""
    backend.response = []
    result = await harness.call(
        "artifact_list", {"metadata": {"fr_id": ["a", "b"]}},
    )
    assert "error" in result
    assert result["error"]["code"] == "invalid"
    assert "scalar" in result["error"]["message"]
    assert backend.calls == []


@pytest.mark.asyncio
async def test_artifact_list_rejects_bad_since(harness, backend):
    backend.response = []
    result = await harness.call("artifact_list", {"since": "not-a-time"})
    assert "error" in result
    assert backend.calls == []


# -- metadata-filter / timeframe parsing ------------------------------------


def test_parse_metadata_filter_absent_returns_none():
    assert _parse_metadata_filter(None) is None
    assert _parse_metadata_filter("") is None
    assert _parse_metadata_filter({}) is None


def test_parse_metadata_filter_accepts_scalars():
    out = _parse_metadata_filter({"a": "x", "n": 2, "b": True})
    assert out == {"a": "x", "n": 2, "b": True}


def test_parse_metadata_filter_rejects_non_object():
    with pytest.raises(ValueError):
        _parse_metadata_filter("[1, 2]")
    with pytest.raises(ValueError):
        _parse_metadata_filter("not json")


def test_parse_metadata_filter_rejects_path_shaped_key():
    with pytest.raises(ValueError):
        _parse_metadata_filter({"a.b": "x"})


def test_parse_metadata_filter_rejects_null_value():
    with pytest.raises(ValueError):
        _parse_metadata_filter({"a": None})


def test_parse_metadata_filter_rejects_oversized_int():
    # A value beyond signed-64-bit can't be bound into SQLite; the
    # parser rejects it up front so it surfaces as a structured error
    # attributed to the bad input rather than an OverflowError escaping
    # the backend envelope.
    with pytest.raises(ValueError):
        _parse_metadata_filter({"n": 10 ** 100})
    with pytest.raises(ValueError):
        _parse_metadata_filter({"n": -(10 ** 100)})


def test_parse_metadata_filter_accepts_max_int64():
    # The boundary value itself must still be accepted.
    out = _parse_metadata_filter({"hi": 2 ** 63 - 1, "lo": -(2 ** 63)})
    assert out == {"hi": 2 ** 63 - 1, "lo": -(2 ** 63)}


def test_parse_timestamp_forms():
    assert parse_timestamp(None) is None
    assert parse_timestamp("") is None
    assert parse_timestamp(1772323200) == 1772323200.0
    assert parse_timestamp("1772323200") == 1772323200.0
    assert parse_timestamp("2026-03-01T00:00:00Z") == pytest.approx(1772323200.0)
    # Naive ISO is assumed UTC (matches how created_at is stamped).
    assert parse_timestamp("2026-03-01") == pytest.approx(1772323200.0)
    # ISO-8601 *basic* format (no separators) must parse as a date,
    # not be misread as the epoch 20260301.0 (≈1970) by float().
    assert parse_timestamp("20260301") == pytest.approx(1772323200.0)
    # A real 10-digit epoch string is not valid ISO, so it still
    # falls through to the numeric branch unchanged.
    assert parse_timestamp("1772323200") == 1772323200.0


def test_parse_timestamp_rejects_garbage_and_bool():
    with pytest.raises(ValueError):
        parse_timestamp("nope")
    with pytest.raises(ValueError):
        parse_timestamp(True)


def test_parse_timestamp_rejects_non_finite():
    """nan / inf parse as floats but aren't meaningful cutoffs and
    would overflow datetime.fromtimestamp in the local store."""
    for bad in (float("nan"), float("inf"), float("-inf"), "nan", "inf", "1e400"):
        with pytest.raises(ValueError):
            parse_timestamp(bad)


def test_parse_timestamp_rejects_out_of_range_epoch():
    """Finite but unrepresentable epochs (1e20) must be rejected
    here, not deferred to a datetime.fromtimestamp overflow inside
    the local store (which is outside the sqlite3.Error envelope)."""
    for bad in (1e20, -1e20, "1e20"):
        with pytest.raises(ValueError):
            parse_timestamp(bad)


# -- artifact_metadata --------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_metadata_pulls_id_through(harness, backend):
    backend.response = {"id": "art_a", "size_bytes": 42}
    result = await harness.call("artifact_metadata", {"id": "art_a"})
    assert result == {"id": "art_a", "size_bytes": 42}
    assert backend.calls == [("metadata", {"id": "art_a"})]


@pytest.mark.asyncio
async def test_artifact_metadata_rejects_missing_id(harness, backend):
    result = await harness.call("artifact_metadata", {})
    assert result == {"error": {"code": "invalid", "message": "id is required"}}
    assert backend.calls == []


# -- artifact_get -------------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_get_threads_offset_and_max_chars(harness, backend):
    backend.response = {"text": "hello"}
    await harness.call("artifact_get", {"id": "art_a", "offset": 50, "max_chars": 200})
    assert backend.calls == [(
        "get",
        {"id": "art_a", "offset": 50, "max_chars": 200},
    )]


@pytest.mark.asyncio
async def test_artifact_get_coerces_string_numerics(harness, backend):
    """Bus clients sometimes pass numeric args as strings (JSON
    payload origin); the handler should coerce rather than reject.
    """
    backend.response = {"text": ""}
    await harness.call("artifact_get", {"id": "art_a", "offset": "100", "max_chars": "50"})
    op, kwargs = backend.calls[0]
    assert kwargs == {"id": "art_a", "offset": 100, "max_chars": 50}


@pytest.mark.asyncio
async def test_artifact_get_rejects_bad_offset(harness, backend):
    """Provided-but-non-numeric ints are an explicit error rather
    than a silent fallback to default. Silent fallback would mean
    ``offset='abc'`` becomes ``offset=0`` and starts returning
    different content than the caller asked for.
    """
    result = await harness.call("artifact_get", {"id": "art_a", "offset": "abc"})
    assert result == {"error": {"code": "invalid", "message": "offset must be an integer"}}
    assert backend.calls == []


@pytest.mark.asyncio
async def test_artifact_grep_rejects_bad_max_chars(harness, backend):
    result = await harness.call("artifact_grep", {
        "id": "art_a", "pattern": "needle", "max_chars": "wat",
    })
    assert result == {"error": {"code": "invalid", "message": "max_chars must be an integer"}}
    assert backend.calls == []


# -- artifact_head / tail -----------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_head_and_tail(harness, backend):
    backend.response = {"text": ""}
    await harness.call("artifact_head", {"id": "art_a", "lines": 10})
    await harness.call("artifact_tail", {"id": "art_a", "lines": 5, "max_chars": 100})
    assert backend.calls[0] == ("head", {"id": "art_a", "lines": 10, "max_chars": 4000})
    assert backend.calls[1] == ("tail", {"id": "art_a", "lines": 5, "max_chars": 100})


# -- artifact_grep ------------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_grep_requires_pattern(harness, backend):
    result = await harness.call("artifact_grep", {"id": "art_a"})
    assert result == {"error": {"code": "invalid", "message": "pattern is required"}}
    assert backend.calls == []


@pytest.mark.asyncio
async def test_artifact_grep_threads_caps(harness, backend):
    backend.response = {"matches": []}
    await harness.call("artifact_grep", {
        "id": "art_a", "pattern": "needle",
        "context_lines": 3, "max_matches": 5, "max_chars": 1000,
    })
    assert backend.calls == [(
        "grep",
        {"id": "art_a", "pattern": "needle", "context_lines": 3, "max_matches": 5, "max_chars": 1000},
    )]


# -- artifact_excerpt ---------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_excerpt_requires_line_range(harness, backend):
    result = await harness.call("artifact_excerpt", {"id": "art_a", "start_line": 5})
    # Names the missing arg explicitly rather than the previous
    # combined "start_line and end_line are required" message —
    # easier to debug when only one is missing.
    assert result == {"error": {"code": "invalid", "message": "end_line is required"}}
    assert backend.calls == []


@pytest.mark.asyncio
async def test_artifact_excerpt_rejects_non_integer_lines(harness, backend):
    result = await harness.call("artifact_excerpt", {
        "id": "art_a", "start_line": "abc", "end_line": 25,
    })
    assert result == {"error": {"code": "invalid", "message": "start_line must be an integer"}}
    assert backend.calls == []


@pytest.mark.asyncio
async def test_int_args_reject_booleans(harness, backend):
    """``bool`` is a subclass of ``int`` in Python, so a JSON
    client typo (e.g., ``max_chars: true``) would otherwise
    silently coerce to ``max_chars=1`` and return very different
    content than the caller intended. Reject explicitly.
    """
    for op, args in [
        ("artifact_get", {"id": "art_a", "max_chars": True}),
        ("artifact_head", {"id": "art_a", "lines": False}),
        ("artifact_excerpt", {"id": "art_a", "start_line": True, "end_line": 10}),
    ]:
        result = await harness.call(op, args)
        assert result["error"]["code"] == "invalid"
        assert "must be an integer" in result["error"]["message"], f"{op} accepted a boolean: {result}"


@pytest.mark.asyncio
async def test_int_args_reject_non_integer_floats(harness, backend):
    """``int(1.9)`` returns ``1`` silently, so ``offset=1.9`` would
    quietly become ``offset=1`` instead of erroring. Reject any
    float whose ``is_integer()`` is false.
    """
    result = await harness.call("artifact_get", {"id": "art_a", "offset": 1.9})
    assert result == {"error": {"code": "invalid", "message": "offset must be an integer"}}
    assert backend.calls == []


@pytest.mark.asyncio
async def test_int_args_accept_integer_valued_floats(harness, backend):
    """JSON encoders can serialize ``1`` as ``1.0``; treating
    integer-valued floats as equivalent is friendlier than
    rejecting a wire-format quirk. ``1.5`` still gets rejected
    by the test above.
    """
    backend.response = {"text": ""}
    await harness.call("artifact_get", {"id": "art_a", "offset": 100.0})
    op, kwargs = backend.calls[0]
    assert kwargs["offset"] == 100
    assert isinstance(kwargs["offset"], int)


@pytest.mark.asyncio
async def test_artifact_excerpt_threads_line_range(harness, backend):
    backend.response = {"lines": []}
    await harness.call("artifact_excerpt", {
        "id": "art_a", "start_line": 10, "end_line": 25, "max_chars": 500,
    })
    assert backend.calls == [(
        "excerpt",
        {"id": "art_a", "start_line": 10, "end_line": 25, "max_chars": 500},
    )]


# -- error envelope passthrough -----------------------------------------------


@pytest.mark.asyncio
async def test_read_skills_type_missing_artifact_error(harness):
    result = await harness.call("artifact_metadata", {"id": "art_missing"})
    assert result == {"error": {"code": "not_found", "message": "artifact not found"}}


@pytest.mark.asyncio
async def test_shutdown_closes_owned_backend(harness):
    """Shutdown closes the SQLite connection used by artifact skills."""
    await harness.call("artifact_create", {"kind": "note", "title": "t", "content": "c"})
    assert harness.agent._backend._conn is not None
    await harness.agent.shutdown()
    assert harness.agent._backend._conn is None


@pytest.mark.asyncio
async def test_artifact_create_uses_local_store_without_config(harness, tmp_path):
    result = await harness.call("artifact_create", {"kind": "note", "title": "t", "content": "c"})
    assert result["id"].startswith("art_")
    assert (tmp_path / "store_artifacts.db").is_file()
    assert (await harness.call("artifact_get", {"id": result["id"]}))["text"] == "c"


def test_advertises_artifact_create_and_import(harness):
    skill_names = {s["name"] for s in harness.registration.skills}
    assert {"artifact_create", "artifact_import"} <= skill_names


def test_artifact_db_path_is_relative_to_config(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text("artifacts:\n  db_path: store.db\n")
    harness = AgentTestHarness(StoreAgent, config_path=str(cfg))
    assert harness.agent._backend._db_path == str(tmp_path / "store.db")


def test_invalid_db_path_uses_default(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text("artifacts:\n  db_path: []\n")
    harness = AgentTestHarness(StoreAgent, config_path=str(cfg))
    assert harness.agent._backend._db_path == str(tmp_path / "store_artifacts.db")


@pytest.mark.asyncio
async def test_shutdown_swallows_backend_close_errors(harness, caplog, monkeypatch):
    async def raise_on_close():
        raise RuntimeError("database wedged")

    with monkeypatch.context() as patch:
        patch.setattr(harness.agent._backend, "close", raise_on_close)
        await harness.agent.shutdown()
    assert "database wedged" in caplog.text


# -- artifact_create ----------------------------------------------------------


@pytest.mark.asyncio
async def test_artifact_create_threads_kwargs(harness, backend):
    backend.response = {"id": "art_xyz", "kind": "note"}
    result = await harness.call("artifact_create", {
        "kind": "note",
        "title": "Hello",
        "content": "Body",
        "metadata": {"k": "v"},
        "source_artifacts": ["art_a"],
        "id": "",
    })
    assert result == {"id": "art_xyz", "kind": "note"}
    op, kwargs = backend.calls[0]
    assert op == "create"
    assert kwargs["kind"] == "note"
    assert kwargs["title"] == "Hello"
    assert kwargs["content"] == "Body"
    assert kwargs["metadata"] == {"k": "v"}
    assert kwargs["source_artifacts"] == ["art_a"]
    # Empty caller-supplied id maps to "" (auto-generate); LocalArtifactStore
    # uses that signal to mint a fresh art_<hex> id.
    assert kwargs["artifact_id"] == ""


@pytest.mark.asyncio
async def test_artifact_create_validates_required_fields(harness, backend):
    cases = [
        ({}, "kind is required"),
        ({"kind": "note"}, "title is required"),
        ({"kind": "note", "title": "t"}, "content must be a string"),
        ({"kind": "note", "title": "t", "content": "x", "metadata": "not-an-object"}, "metadata must be an object"),
        ({"kind": "note", "title": "t", "content": "x", "source_artifacts": "not-a-list"}, "source_artifacts must be an array"),
        # Falsey-but-invalid types used to slip past
        # ``args.get("metadata") or {}`` since the falsey value
        # was coerced into the default before the type check.
        ({"kind": "note", "title": "t", "content": "x", "metadata": []}, "metadata must be an object"),
        ({"kind": "note", "title": "t", "content": "x", "source_artifacts": 0}, "source_artifacts must be an array"),
    ]
    for args, expected in cases:
        result = await harness.call("artifact_create", args)
        assert result == {"error": {"code": "invalid", "message": expected}}, f"input={args!r}"
    # None of these should have reached the backend.
    assert backend.calls == []


