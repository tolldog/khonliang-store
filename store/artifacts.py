"""Shared helpers for Store's artifact skills."""

from __future__ import annotations

import hmac
import json
import math
from datetime import datetime, timezone
from typing import Any, Optional


def artifact_error(code: str, message: str) -> dict[str, Any]:
    """Wire error returned by Store skills."""
    return {"error": {"code": code, "message": message}}


def skill_artifact_result(result: dict[str, Any]) -> dict[str, Any]:
    """Translate a local read error into the Store skill envelope."""
    error = result.get("error")
    if not isinstance(error, str):
        return result
    if error == "artifact not found":
        code = "not_found"
    elif error == "local store error":
        code = "unavailable"
    else:
        code = "invalid"
    return artifact_error(code, error)


def operator_import_signature(
    secret: str, rows: list[Any], dry_run: bool, timestamp: int, nonce: str,
) -> str:
    """Sign an artifact_import batch with the operator's environment secret.

    Use ``int(time.time())`` and a fresh ``uuid.uuid4().hex`` as
    ``operator_timestamp`` and ``operator_nonce``. Pass both values,
    ``rows``, ``dry_run`` and the returned ``operator_signature`` to the
    skill. Re-sign with a fresh nonce to retry a batch; never pass the
    secret to the skill. Both Store and the operator source the secret from
    ``KHONLIANG_STORE_IMPORT_SECRET`` in their own environments.
    """
    signed = json.dumps(
        {"rows": rows, "dry_run": dry_run, "operator_timestamp": timestamp, "operator_nonce": nonce},
        sort_keys=True, separators=(",", ":"), allow_nan=False,
    )
    return hmac.digest(secret.encode("utf-8"), signed.encode("utf-8"), "sha256").hex()


# Normalize the listing skill's since cutoff to UTC epoch seconds.


def _finite_epoch(ts: float) -> float:
    """Return ``ts`` if it's a usable epoch, else raise ``ValueError``.

    Rejects two ways a float can be a valid number yet a useless
    cutoff, both of which would otherwise raise deep inside the
    local store's ``datetime.fromtimestamp`` (in ``_epoch_to_iso``,
    *outside* the ``sqlite3.Error`` envelope) and crash the skill
    call instead of yielding a structured error:

    * non-finite — ``float("nan")`` / ``float("inf")`` parse cleanly
      but aren't meaningful timestamps;
    * out of range — a finite but absurd magnitude (``1e20``) is past
      what ``datetime`` can represent and raises
      ``OverflowError`` / ``OSError``.

    The representability probe uses the same ``fromtimestamp`` call
    the local store will make, so anything that survives here is
    safe to format downstream.
    """
    if not math.isfinite(ts):
        raise ValueError("since must be a finite epoch or ISO-8601 timestamp")
    try:
        datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError("since is out of the representable timestamp range") from exc
    return ts


def parse_timestamp(value: Any) -> Optional[float]:
    """Coerce an epoch number or ISO-8601 string to epoch seconds (UTC).

    Returns ``None`` for ``None`` / empty input (no cutoff).
    Accepts:

    * ``int`` / ``float`` — already epoch seconds (``bool`` is
      rejected: ``True``/``False`` would silently become 1.0/0.0;
      ``nan`` / ``inf`` are rejected: a non-finite cutoff isn't a
      meaningful timestamp and would later overflow
      ``datetime.fromtimestamp`` in the local store).
    * a numeric string (``"1780870948"``) — parsed as epoch.
    * an ISO-8601 string (``"2026-06-07T10:30:00Z"`` or naive
      ``"2026-06-07"``). A trailing ``Z`` is honored; a naive
      timestamp is assumed UTC to match how the local store stamps
      ``created_at`` (SQLite ``'now'`` is UTC).

    Raises ``ValueError`` on any other shape so the skill handler
    can surface a structured error rather than silently dropping
    the filter.
    """
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError("since must be an epoch number or ISO-8601 timestamp")
    if isinstance(value, (int, float)):
        return _finite_epoch(float(value))
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        # Try ISO-8601 *first*. A basic-format date like
        # ``"20260301"`` is a valid ISO date but also parses through
        # ``float`` — if float ran first it'd be misread as the epoch
        # ``20260301.0`` (≈1970-08-22) and silently filter against
        # the wrong instant. Genuine epoch strings aren't ambiguous
        # the other way: a 10-digit integer, or any value with ``.``
        # / ``e``, is not valid ISO, so it falls through to the
        # numeric branch below. ``fromisoformat`` doesn't accept the
        # ``Z`` zone designator before 3.11, so swap it for ``+00:00``.
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        try:
            dt = datetime.fromisoformat(iso)
        except ValueError:
            pass
        else:
            if dt.tzinfo is None:
                # Naive timestamp assumed UTC, matching how the local
                # store stamps ``created_at`` (SQLite ``'now'`` is UTC).
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        # Not ISO — treat it as a bare epoch number. ``float`` also
        # parses ``"nan"`` / ``"inf"`` — ``_finite_epoch`` rejects
        # those (and out-of-range magnitudes) so a useless cutoff
        # can't slip through.
        try:
            return _finite_epoch(float(s))
        except ValueError as exc:
            raise ValueError(
                "since must be an epoch number or ISO-8601 timestamp"
            ) from exc
    raise ValueError("since must be an epoch number or ISO-8601 timestamp")
