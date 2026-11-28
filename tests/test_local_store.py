"""Tests for the SQLite-backed local artifact store.

Covers schema initialization, the ``create()`` write path, all
seven read operations against the same data, and edge cases the
bus's implementation already handles (size cap, regex grep,
line-range excerpts, list filters / limit caps).

Each test gets its own temp DB so they're isolation-safe.
"""

from __future__ import annotations

import pytest

from store.local_store import (
    LocalArtifactStore,
    MAX_ARTIFACT_BYTES,
    MAX_GREP_MATCHES,
    MAX_GREP_PATTERN_LEN,
    MAX_LIST_LIMIT,
)


@pytest.fixture
async def backend(tmp_path):
    """Per-test LocalArtifactStore against a fresh temp SQLite file.

    Async generator so we can ``await backend.close()`` in the
    teardown — closes the connection cleanly even when the test
    fails mid-flight.
    """
    db_path = str(tmp_path / "store.db")
    store = LocalArtifactStore(db_path)
    try:
        yield store
    finally:
        await store.close()


# -- create -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_returns_metadata_with_generated_id(backend):
    meta = await backend.create(
        kind="note", title="hello", content="hi there",
    )
    assert meta["kind"] == "note"
    assert meta["title"] == "hello"
    assert meta["id"].startswith("art_")
    # Wire compatibility with the bus: size_bytes counts UTF-8
    # bytes; sha256 is the hex digest of those same bytes.
    assert meta["size_bytes"] == 8
    assert meta["sha256"] == (
        # sha256("hi there"), computed once at test-write time so
        # this also catches accidental hashing-input changes.
        "9b96a1fe1d548cbbc960cc6a0286668fd74a763667b06366fb2324269fcabaa4"
    )


@pytest.mark.asyncio
async def test_create_preserves_caller_supplied_id(backend):
    meta = await backend.create(
        kind="note", title="t", content="c", artifact_id="art_custom",
    )
    assert meta["id"] == "art_custom"


@pytest.mark.asyncio
async def test_create_rejects_missing_kind_or_title(backend):
    assert (await backend.create(kind="", title="t", content="c")) == {
        "error": {"code": "invalid", "message": "kind is required"}
    }
    assert (await backend.create(kind="note", title="", content="c")) == {
        "error": {"code": "invalid", "message": "title is required"}
    }


@pytest.mark.asyncio
async def test_create_rejects_oversized_content(backend):
    big = "a" * (MAX_ARTIFACT_BYTES + 1)
    result = await backend.create(kind="note", title="t", content=big)
    assert result["error"]["code"] == "capacity"
    assert "exceeds maximum size" in result["error"]["message"]


@pytest.mark.asyncio
async def test_create_rejects_duplicate_id(backend):
    await backend.create(
        kind="note", title="t", content="c", artifact_id="art_dup",
    )
    second = await backend.create(
        kind="note", title="t", content="c", artifact_id="art_dup",
    )
    assert second["error"]["code"] == "conflict"
    assert "duplicate" in second["error"]["message"]


@pytest.mark.asyncio
async def test_duplicate_id_failure_doesnt_lock_subsequent_writes(backend):
    """A conflict must roll back the transaction before another write."""
    await backend.create(kind="note", title="A", content="x", artifact_id="art_x")
    err = await backend.create(kind="note", title="B", content="y", artifact_id="art_x")
    assert err["error"]["code"] == "conflict"
    assert (await backend.get("art_x"))["text"] == "x"
    # Subsequent unrelated write must succeed — proves the
    # transaction was rolled back rather than left in the failed
    # state.
    next_ok = await backend.create(kind="note", title="C", content="z")
    assert next_ok.get("id", "").startswith("art_")
    assert next_ok["title"] == "C"


@pytest.mark.asyncio
async def test_create_persists_metadata_and_source_artifacts_as_json(backend):
    meta = await backend.create(
        kind="note", title="t", content="c",
        metadata={"source": "test", "n": 1},
        source_artifacts=["art_a", "art_b"],
    )
    # Round-tripped through SQLite TEXT columns + json decode.
    assert meta["metadata"] == {"source": "test", "n": 1}
    assert meta["source_artifacts"] == ["art_a", "art_b"]


@pytest.mark.asyncio
async def test_create_rejects_non_json_serializable_metadata(backend):
    """``json.dumps`` raises ``TypeError`` on unsupported types
    (datetime, bytes, set). The handler must catch that and
    return a clean envelope rather than letting the exception
    bubble up and crash the skill call.
    """
    import datetime
    result = await backend.create(
        kind="note", title="t", content="c",
        metadata={"when": datetime.datetime.now()},
    )
    assert result["error"]["code"] == "invalid"
    assert "JSON-serializable" in result["error"]["message"]


@pytest.mark.asyncio
async def test_create_rejects_circular_reference_metadata(backend):
    """``json.dumps`` raises ``ValueError`` (not TypeError) on
    circular references. Catching only TypeError would let
    these crash the skill call. Bus clients passing structured
    args round-tripped through pickle/yaml could realistically
    construct circular shapes — the explicit guard keeps the
    handler's contract honest.
    """
    cycle: dict = {"k": "v"}
    cycle["self"] = cycle
    result = await backend.create(
        kind="note", title="t", content="c", metadata=cycle,
    )
    assert result["error"]["code"] == "invalid"
    assert "JSON-serializable" in result["error"]["message"]


# -- metadata -----------------------------------------------------------------


@pytest.mark.asyncio
async def test_metadata_returns_error_envelope_for_missing(backend):
    assert (await backend.metadata("art_nope")) == {"error": "artifact not found"}


@pytest.mark.asyncio
async def test_metadata_round_trips_after_create(backend):
    created = await backend.create(kind="note", title="t", content="c")
    fetched = await backend.metadata(created["id"])
    # Same id, kind, title, sha256 — created_at may differ in
    # representation but both are present.
    for field in ("id", "kind", "title", "sha256", "size_bytes"):
        assert created[field] == fetched[field], field


# -- list ---------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_returns_newest_first(backend):
    a = await backend.create(kind="note", title="A", content="aaa")
    b = await backend.create(kind="note", title="B", content="bbb")
    items = await backend.list()
    # Reversed-insert order — list() emits newest first.
    assert isinstance(items, list)
    ids = [item["id"] for item in items]
    assert ids[0] == b["id"]
    assert ids[1] == a["id"]


@pytest.mark.asyncio
async def test_list_filters_by_kind_session_producer(backend):
    await backend.create(kind="note", title="A", content="x", session_id="s1")
    await backend.create(kind="log", title="B", content="x", session_id="s1")
    await backend.create(kind="note", title="C", content="x", session_id="s2", producer="agent-x")

    by_kind = await backend.list(kind="note")
    assert {a["title"] for a in by_kind} == {"A", "C"}

    by_session = await backend.list(session_id="s1")
    assert {a["title"] for a in by_session} == {"A", "B"}

    by_producer = await backend.list(producer="agent-x")
    assert {a["title"] for a in by_producer} == {"C"}


@pytest.mark.asyncio
async def test_list_metadata_subset_match(backend):
    """``metadata={k: v}`` returns only artifacts whose stored
    metadata contains that pair (the reviewer's
    ``list_reviews(fr_id=...)`` shape)."""
    await backend.create(
        kind="reviewer_artifact_review", title="A", content="x",
        metadata={"review_kind": "diff", "fr_id": "fr_x", "project": "khonliang"},
    )
    await backend.create(
        kind="reviewer_artifact_review", title="B", content="x",
        metadata={"review_kind": "diff", "fr_id": "fr_y", "project": "khonliang"},
    )
    hits = await backend.list(metadata={"fr_id": "fr_x"})
    assert {a["title"] for a in hits} == {"A"}
    # The surviving row still carries its full metadata dict.
    assert hits[0]["metadata"]["project"] == "khonliang"


@pytest.mark.asyncio
async def test_list_metadata_multi_key_ands(backend):
    """Multiple metadata pairs AND together."""
    await backend.create(
        kind="r", title="A", content="x",
        metadata={"fr_id": "fr_x", "review_kind": "diff"},
    )
    await backend.create(
        kind="r", title="B", content="x",
        metadata={"fr_id": "fr_x", "review_kind": "spec"},
    )
    hits = await backend.list(metadata={"fr_id": "fr_x", "review_kind": "spec"})
    assert {a["title"] for a in hits} == {"B"}


@pytest.mark.asyncio
async def test_list_metadata_absent_key_excludes(backend):
    """A filter key absent from a row's metadata excludes it (no
    match on a missing key, not a match-on-null)."""
    await backend.create(
        kind="r", title="A", content="x", metadata={"review_kind": "diff"},
    )
    hits = await backend.list(metadata={"fr_id": "fr_x"})
    assert hits == []


@pytest.mark.asyncio
async def test_list_metadata_composes_with_kind(backend):
    """metadata filter ANDs with the existing kind filter."""
    await backend.create(
        kind="reviewer_artifact_review", title="A", content="x",
        metadata={"fr_id": "fr_x"},
    )
    await backend.create(
        kind="note", title="B", content="x", metadata={"fr_id": "fr_x"},
    )
    hits = await backend.list(
        kind="reviewer_artifact_review", metadata={"fr_id": "fr_x"},
    )
    assert {a["title"] for a in hits} == {"A"}


@pytest.mark.asyncio
async def test_list_metadata_matches_non_string_scalars(backend):
    """Numeric / boolean metadata values match through
    json_extract's scalar typing."""
    await backend.create(
        kind="r", title="A", content="x",
        metadata={"round": 2, "final": True},
    )
    await backend.create(
        kind="r", title="B", content="x",
        metadata={"round": 3, "final": False},
    )
    by_num = await backend.list(metadata={"round": 2})
    assert {a["title"] for a in by_num} == {"A"}
    by_bool = await backend.list(metadata={"final": True})
    assert {a["title"] for a in by_bool} == {"A"}


@pytest.mark.asyncio
async def test_list_metadata_bool_not_conflated_with_int(backend):
    """``json_extract`` coerces JSON ``true``/``false`` to ``1``/``0``;
    the filter must keep booleans distinct from numeric 0/1 so
    scalar equality stays honest both ways."""
    await backend.create(
        kind="r", title="BoolTrue", content="x", metadata={"flag": True},
    )
    await backend.create(
        kind="r", title="IntOne", content="x", metadata={"flag": 1},
    )
    await backend.create(
        kind="r", title="BoolFalse", content="x", metadata={"flag": False},
    )
    await backend.create(
        kind="r", title="IntZero", content="x", metadata={"flag": 0},
    )
    # bool True matches only the bool row, not int 1.
    assert {a["title"] for a in await backend.list(metadata={"flag": True})} == {
        "BoolTrue"
    }
    # int 1 matches only the int row, not bool True.
    assert {a["title"] for a in await backend.list(metadata={"flag": 1})} == {
        "IntOne"
    }
    # bool False vs int 0 symmetric.
    assert {a["title"] for a in await backend.list(metadata={"flag": False})} == {
        "BoolFalse"
    }
    assert {a["title"] for a in await backend.list(metadata={"flag": 0})} == {
        "IntZero"
    }


@pytest.mark.asyncio
async def test_list_metadata_null_matches_json_null(backend):
    """A ``None`` filter must match a stored JSON null — and ONLY a
    JSON null, not a missing member. This keeps the SQLite backend in
    parity with the bus-side ``metadata_matches``; ``json_extract = NULL``
    would never match, so the predicate uses ``json_type = 'null'``.
    """
    await backend.create(
        kind="r", title="HasNull", content="x", metadata={"opt": None},
    )
    await backend.create(
        kind="r", title="HasValue", content="x", metadata={"opt": "set"},
    )
    await backend.create(
        kind="r", title="Missing", content="x", metadata={"other": 1},
    )
    hits = await backend.list(metadata={"opt": None})
    assert {a["title"] for a in hits} == {"HasNull"}


@pytest.mark.asyncio
async def test_list_metadata_oversized_int_returns_envelope(backend):
    """A direct/composite caller bypassing the skill parser can still
    hand the backend an out-of-range integer. It must degrade to a
    structured error envelope, not let OverflowError escape."""
    out = await backend.list(metadata={"n": 10 ** 100})
    assert isinstance(out, dict)
    assert "error" in out


@pytest.mark.asyncio
async def test_list_since_cutoff_filters_by_created_at(backend):
    """``since`` (epoch seconds) drops rows created before it and
    composes with metadata + kind."""
    conn = backend._connect()
    # Two rows with explicit created_at straddling the cutoff.
    conn.execute(
        "INSERT INTO artifacts (id, kind, title, size_bytes, sha256, "
        "content, metadata, created_at) VALUES "
        "('art_old', 'r', 'old', 0, '', '', '{\"t\":\"x\"}', "
        "'2026-01-01T00:00:00.000Z')",
    )
    conn.execute(
        "INSERT INTO artifacts (id, kind, title, size_bytes, sha256, "
        "content, metadata, created_at) VALUES "
        "('art_new', 'r', 'new', 0, '', '', '{\"t\":\"x\"}', "
        "'2026-06-01T00:00:00.000Z')",
    )
    conn.commit()
    # 2026-03-01 epoch cutoff: only the June row survives.
    cutoff = 1772323200.0  # 2026-03-01T00:00:00Z
    hits = await backend.list(since=cutoff)
    assert {a["id"] for a in hits} == {"art_new"}
    # Composes with metadata.
    hits2 = await backend.list(since=cutoff, metadata={"t": "x"})
    assert {a["id"] for a in hits2} == {"art_new"}


@pytest.mark.asyncio
async def test_list_since_submillisecond_cutoff_ceils(backend):
    """A sub-ms ``since`` must not admit ms-precision rows that are
    fractionally older. With a cutoff of …00.1239Z, the row stamped
    …00.123Z predates it and is excluded; …00.124Z is included."""
    conn = backend._connect()
    for ms in ("123", "124"):
        conn.execute(
            "INSERT INTO artifacts (id, kind, title, size_bytes, sha256, "
            "content, metadata, created_at) VALUES "
            f"('art_{ms}', 'r', '{ms}', 0, '', '', '{{}}', "
            f"'2026-03-01T00:00:00.{ms}Z')",
        )
    conn.commit()
    # cutoff = 2026-03-01T00:00:00.1239Z (sub-ms). Ceiling → .124Z.
    cutoff = 1772323200.1239
    hits = await backend.list(since=cutoff)
    assert {a["id"] for a in hits} == {"art_124"}


@pytest.mark.asyncio
async def test_list_metadata_key_is_matched_literally_not_as_path(backend):
    """A dotted key matches a literal top-level member, not a
    nested path — the quoted JSON path keeps the match flat for
    direct backend callers that bypass the handler's key
    validation."""
    await backend.create(
        kind="r", title="flat", content="x", metadata={"a.b": "hit"},
    )
    await backend.create(
        kind="r", title="nested", content="x", metadata={"a": {"b": "miss"}},
    )
    # Matches the literal "a.b" member only — the nested {"a":{"b":...}}
    # row must NOT be reinterpreted as a path traversal.
    hits = await backend.list(metadata={"a.b": "hit"})
    assert {a["title"] for a in hits} == {"flat"}


@pytest.mark.asyncio
async def test_list_metadata_double_quote_key_returns_error(backend):
    """A metadata key containing a double quote can't be expressed
    as a SQLite JSON path (``""`` is not an escape there), so a
    direct backend caller bypassing the handler gets a clean error
    envelope rather than a silently-never-matching query."""
    await backend.create(
        kind="r", title="A", content="x", metadata={'a"b': "v"},
    )
    result = await backend.list(metadata={'a"b': "v"})
    assert isinstance(result, dict)
    assert "double quote" in result["error"]


@pytest.mark.asyncio
async def test_list_out_of_range_since_returns_error(backend):
    """A direct backend caller bypassing ``parse_timestamp`` can pass
    an out-of-range epoch; ``_epoch_to_iso`` must surface it as a
    structured error envelope, not a raw OverflowError/OSError that
    crashes the read path outside the sqlite3.Error guard."""
    result = await backend.list(since=1e20)
    assert isinstance(result, dict)
    assert "range" in result["error"]


@pytest.mark.asyncio
async def test_list_no_metadata_is_backcompat(backend):
    """Absent metadata/since reproduces the unfiltered result."""
    await backend.create(kind="note", title="A", content="x")
    await backend.create(kind="note", title="B", content="x")
    assert len(await backend.list()) == 2


@pytest.mark.asyncio
async def test_list_clamps_limit_to_hard_max(backend):
    """Caller-supplied limit > MAX_LIST_LIMIT must clamp rather
    than honor — protects the agent from a runaway request that
    asks for the entire DB at once.
    """
    for i in range(5):
        await backend.create(kind="note", title=f"a-{i}", content="x")
    # Asking for 10x the hard cap must clamp; we don't have that
    # many rows, so just verify the request didn't blow up and
    # returned <= the cap.
    items = await backend.list(limit=MAX_LIST_LIMIT * 10)
    assert isinstance(items, list)
    assert len(items) <= MAX_LIST_LIMIT


@pytest.mark.asyncio
async def test_list_with_zero_limit_returns_empty(backend):
    """``limit=0`` is a "does anything match?" query — the
    answer must be ``[]``, not a one-row "best effort". Previous
    behavior clamped to 1 and returned a row the caller didn't
    ask for.
    """
    for i in range(3):
        await backend.create(kind="note", title=f"a-{i}", content="x")
    items = await backend.list(limit=0)
    assert items == []


@pytest.mark.asyncio
async def test_list_ordering_stable_under_same_timestamp(tmp_path):
    """When two rows share an identical ``created_at``, ``rowid
    DESC`` (insertion-order monotonic) takes over as the
    tie-breaker so ``list()``'s "newest first" stays stable.
    Random UUID-derived ``id`` sort can't represent insertion
    order, hence the ``rowid`` choice.
    """
    import sqlite3 as _sqlite3
    db_path = str(tmp_path / "ordering.db")
    store = LocalArtifactStore(db_path)
    try:
        # Force-insert three rows with identical created_at so
        # the secondary sort actually matters. Using the raw
        # connection sidesteps create()'s UUID + size accounting
        # but exercises the same SELECT path the public list()
        # uses.
        conn = store._connect()
        for title in ("first", "second", "third"):
            conn.execute(
                """
                INSERT INTO artifacts
                  (id, kind, title, size_bytes, sha256, content, created_at)
                VALUES (?, 'note', ?, 0, '', '', '2026-04-26T00:00:00.000Z')
                """,
                (f"art_{title}", title),
            )
        conn.commit()
        items = await store.list()
        ids = [item["id"] for item in items]
        # Insertion order was first, second, third. With the
        # rowid tie-breaker, "newest first" yields third → second → first.
        assert ids == ["art_third", "art_second", "art_first"]
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_read_methods_return_error_envelope_on_sqlite_failure(tmp_path):
    """Read methods must surface a stable ``{"error": "local
    store error"}`` envelope on sqlite3 failures (DB locked /
    corruption / permission), not raise. ``create()``-side
    handler already does this; the read side now matches.

    Simulates a failure by closing the underlying connection
    out from under the store: subsequent reads see
    ``ProgrammingError: Cannot operate on a closed database`` —
    a ``sqlite3.Error`` subclass.
    """
    import sqlite3 as _sqlite3
    store = LocalArtifactStore(str(tmp_path / "broken.db"))
    # Force connection open + close it underneath the store so
    # the cached _conn is now invalid.
    store._connect().close()
    for op_name, coro in [
        ("metadata", store.metadata("art_x")),
        ("list", store.list()),
        ("get", store.get("art_x")),
        ("head", store.head("art_x")),
        ("tail", store.tail("art_x")),
        ("grep", store.grep("art_x", pattern="foo")),
        ("excerpt", store.excerpt("art_x", start_line=1, end_line=5)),
    ]:
        result = await coro
        assert isinstance(result, dict), op_name
        assert result.get("error") == "local store error", (
            f"{op_name} did not surface the expected envelope: {result}"
        )
    # After the failure, the store is in a degraded state; close
    # is idempotent so the test cleanup still works.
    await store.close()


# -- get ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_returns_bounded_window(backend):
    created = await backend.create(
        kind="note", title="t", content="abcdefghij",
    )
    payload = await backend.get(created["id"], offset=2, max_chars=4)
    assert payload["text"] == "cdef"
    assert payload["truncated"] is True
    assert payload["artifact"]["id"] == created["id"]


@pytest.mark.asyncio
async def test_get_truncated_false_when_window_covers_remainder(backend):
    created = await backend.create(kind="note", title="t", content="abc")
    payload = await backend.get(created["id"], offset=0, max_chars=100)
    assert payload["text"] == "abc"
    assert payload["truncated"] is False


@pytest.mark.asyncio
async def test_get_missing_artifact_returns_error_envelope(backend):
    assert (await backend.get("art_nope")) == {"error": "artifact not found"}


# -- head / tail --------------------------------------------------------------


@pytest.mark.asyncio
async def test_head_returns_first_n_lines(backend):
    body = "\n".join(f"line {i}" for i in range(10))
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.head(created["id"], lines=3)
    assert payload["text"] == "line 0\nline 1\nline 2"
    assert payload["truncated"] is True


@pytest.mark.asyncio
async def test_tail_includes_line_range_metadata(backend):
    body = "\n".join(f"line {i}" for i in range(10))
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.tail(created["id"], lines=2)
    # Tail emits inclusive 1-indexed start_line/end_line so the
    # caller can locate the slice within the original artifact.
    assert payload["text"] == "line 8\nline 9"
    assert payload["start_line"] == 9
    assert payload["end_line"] == 10


@pytest.mark.asyncio
async def test_tail_with_zero_lines_signals_empty_via_zero_range(backend):
    """``lines=0`` selects nothing. Previously ``start_line``
    came back as ``len(content_lines)+1`` while ``end_line``
    stayed at ``len`` — start > end, broken invariant. Now both
    collapse to 0 to signal "no content" without violating the
    line-range contract.
    """
    body = "\n".join(f"line {i}" for i in range(5))
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.tail(created["id"], lines=0)
    assert payload["text"] == ""
    assert payload["start_line"] == 0
    assert payload["end_line"] == 0
    assert payload["start_line"] <= payload["end_line"]


# -- excerpt ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_excerpt_returns_inclusive_range(backend):
    body = "\n".join(f"line {i}" for i in range(10))
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.excerpt(created["id"], start_line=3, end_line=5)
    assert payload["text"] == "line 2\nline 3\nline 4"
    assert payload["start_line"] == 3
    assert payload["end_line"] == 5


@pytest.mark.asyncio
async def test_excerpt_past_eof_signals_empty_via_zero_range(backend):
    """Same line-range invariant as tail: when ``start_line`` is
    beyond the artifact's last line, the response previously
    reported ``start_line=<requested>`` and ``end_line=<len>``,
    yielding ``start > end``. Now both collapse to 0.
    """
    body = "line 0\nline 1\nline 2"  # 3 lines
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.excerpt(created["id"], start_line=10, end_line=20)
    assert payload["text"] == ""
    assert payload["start_line"] == 0
    assert payload["end_line"] == 0
    assert payload["start_line"] <= payload["end_line"]


# -- grep ---------------------------------------------------------------------


@pytest.mark.asyncio
async def test_grep_returns_match_blocks(backend):
    body = "alpha\nfoo bar\nbeta\nfoo baz\ngamma"
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.grep(
        created["id"], pattern=r"foo", context_lines=0, max_matches=10,
    )
    assert payload["matches"] == 2
    assert payload["returned_matches"] == 2
    assert "foo bar" in payload["text"]
    assert "foo baz" in payload["text"]


@pytest.mark.asyncio
async def test_grep_caps_max_matches(backend):
    """Asking for more matches than ``MAX_GREP_MATCHES`` clamps;
    the request returns successfully rather than erroring so an
    overzealous caller still gets a useful answer.
    """
    body = "\n".join("hit" for _ in range(MAX_GREP_MATCHES + 5))
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.grep(
        created["id"],
        pattern=r"hit",
        max_matches=MAX_GREP_MATCHES * 10,
    )
    assert payload["returned_matches"] <= MAX_GREP_MATCHES
    # ``matches`` is the total hit count (not capped) so the
    # caller can tell their request was over-clamped.
    assert payload["matches"] == MAX_GREP_MATCHES + 5


@pytest.mark.asyncio
async def test_grep_invalid_regex_returns_error(backend):
    created = await backend.create(kind="note", title="t", content="abc")
    payload = await backend.grep(created["id"], pattern="[")
    assert "error" in payload
    assert "invalid regex" in payload["error"]


@pytest.mark.asyncio
async def test_grep_redos_pattern_does_not_hang(backend):
    """A catastrophic-backtracking pattern over an adversarial body
    must not wedge the to_thread worker. Under the stdlib ``re``
    engine ``(?:a|a)*$`` over ``"a"*N + "!"`` runs unbounded; the
    ``regex``-module ``timeout=`` guard converts it into a structured
    error well inside the per-line budget. The assertion that the
    whole call returns at all (pytest would otherwise hang) is the
    real regression check.
    """
    body = "a" * 80 + "!"
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.grep(created["id"], pattern=r"(?:a|a)*$")
    # Either it completed fast (no catastrophic blowup) or the timeout
    # guard fired — both are acceptable; an escaped exception / hang is
    # not. If the guard fired we get a structured error envelope.
    assert "error" not in payload or "timed out" in payload["error"]


@pytest.mark.asyncio
async def test_grep_pattern_too_long_rejected(backend):
    created = await backend.create(kind="note", title="t", content="abc")
    payload = await backend.grep(
        created["id"], pattern="a" * (MAX_GREP_PATTERN_LEN + 1),
    )
    assert "error" in payload
    assert "too long" in payload["error"]


@pytest.mark.asyncio
async def test_grep_large_cheap_artifact_counts_fully(backend):
    """A large but cheap-to-scan body must return the FULL match
    count. The per-line ReDoS timeout only fires on a catastrophic
    line, never on legitimate cheap content, so the count is exact.
    """
    body = "\n".join("foo" for _ in range(50_000))
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.grep(created["id"], pattern=r"foo", max_matches=0)
    assert "error" not in payload
    assert payload["matches"] == 50_000
    assert payload["returned_matches"] == 0


@pytest.mark.asyncio
async def test_grep_is_line_oriented_no_cross_line_match(backend):
    """grep must match strictly within a line (parity with the
    per-line bus backend). A pattern that spans a line break — a
    literal ``\\n`` or a greedy ``(?s).*`` — must not produce a
    cross-line hit; a within-line match on the same body still counts.
    """
    created = await backend.create(
        kind="note", title="t", content="foo\nbar\nbaz",
    )
    # Cross-line literal: never matches under line-oriented grep.
    spanning = await backend.grep(created["id"], pattern=r"foo\nbar")
    assert spanning["matches"] == 0
    # Greedy DOTALL stays bounded to the line it starts on.
    greedy = await backend.grep(created["id"], pattern=r"(?s)o.*")
    assert greedy["matches"] == 1


@pytest.mark.asyncio
async def test_grep_high_line_count_does_not_false_timeout(backend):
    """A body that is large in *line count* (not regex complexity)
    must scan cleanly and return the full count. There is no
    whole-scan wall-clock cap (only a per-line backtracking timeout),
    so high line count alone never produces a false error. Mirrors
    codex's ``"\\n" * N`` regression case at a test-friendly size.
    """
    body = "x\n" * 300_000  # 300k short lines, trivial pattern
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.grep(created["id"], pattern=r"x", max_matches=0)
    assert "error" not in payload
    assert payload["matches"] == 300_000


@pytest.mark.asyncio
async def test_grep_with_zero_max_matches_returns_count_only(backend):
    """``max_matches=0`` is a "count, don't return" query —
    response carries ``matches=N, returned_matches=0`` so the
    caller can probe for hits cheaply. Previous behavior clamped
    to 1 and returned the first match's content block whether
    the caller wanted it or not.
    """
    body = "alpha\nfoo\nbeta\nfoo\ngamma"
    created = await backend.create(kind="note", title="t", content=body)
    payload = await backend.grep(
        created["id"], pattern=r"foo", max_matches=0,
    )
    assert payload["matches"] == 2
    assert payload["returned_matches"] == 0
    assert payload["text"] == ""


# -- close --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_close_is_idempotent(tmp_path):
    """Repeated close() calls (e.g., shutdown re-runs after a
    failed start) must not raise. Locks in the contract used by
    ``StoreAgent.shutdown``.
    """
    store = LocalArtifactStore(str(tmp_path / "x.db"))
    # Force connection open.
    await store.create(kind="note", title="t", content="c")
    await store.close()
    await store.close()  # second call must be a no-op


# -- ABC create() default -----------------------------------------------------


@pytest.mark.asyncio
async def test_bus_backed_backend_rejects_create():
    """``BusBackedArtifactStore`` inherits the ABC's default
    create() which raises NotImplementedError. The error message
    names the backend so operators can diagnose a misconfigured
    deployment ("backend=bus, but agent_create called").
    """
    from store.artifacts import BusBackedArtifactStore

    backend = BusBackedArtifactStore("http://bus.example")
    try:
        with pytest.raises(NotImplementedError, match="BusBackedArtifactStore"):
            await backend.create(kind="note", title="t", content="c")
    finally:
        await backend.close()
