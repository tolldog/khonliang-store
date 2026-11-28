"""Parse Store's opt-in, ordered kind retention rules."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from fnmatch import fnmatchcase
from typing import Literal

RetentionClass = Literal["transient", "durable", "cache"]

_MIN_IDEMPOTENCY_TTL_SECONDS = 86_400


@dataclass(frozen=True)
class RetentionRule:
    retention_class: RetentionClass
    ttl_seconds: float | None = None
    max_age_seconds: float | None = None


_DURABLE = RetentionRule("durable")


@dataclass(frozen=True)
class LifecyclePolicy:
    enforce: bool = False
    rules: tuple[tuple[str, RetentionRule], ...] = ()
    idempotency_ttl_seconds: float = _MIN_IDEMPOTENCY_TTL_SECONDS

    def rule_for(self, kind: str, stored_class: str | None = None) -> RetentionRule:
        """First matching glob wins. Never downgrade a stored durable class."""
        if stored_class not in (None, "transient", "cache"):
            return _DURABLE
        for pattern, rule in self.rules:
            if fnmatchcase(kind, pattern):
                return rule
        return _DURABLE


def _duration(value: object, name: str) -> float:
    if type(value) in (int, float):
        try:
            seconds = float(value)
        except OverflowError:
            pass
        else:
            if math.isfinite(seconds) and seconds > 0:
                return seconds
    raise ValueError(f"{name} must be a positive finite number of seconds")


def parse_policy(section: Mapping | None = None) -> LifecyclePolicy:
    """Read the lifecycle config section; reject malformed rules, never coerce."""
    if section is None:
        return LifecyclePolicy()
    if not isinstance(section, Mapping) or section.keys() - {"enforce", "rules", "idempotency_ttl_seconds"}:
        raise ValueError("lifecycle must be a mapping of enforce, rules and idempotency_ttl_seconds")
    idempotency_ttl = _duration(
        section.get("idempotency_ttl_seconds", _MIN_IDEMPOTENCY_TTL_SECONDS),
        "lifecycle.idempotency_ttl_seconds",
    )
    if idempotency_ttl < _MIN_IDEMPOTENCY_TTL_SECONDS:
        raise ValueError("lifecycle.idempotency_ttl_seconds must retain keys for at least 24 hours")
    enforce = section.get("enforce", False)
    if type(enforce) is not bool:
        raise ValueError("lifecycle.enforce must be a boolean")
    raw_rules = section.get("rules", {})
    if not isinstance(raw_rules, Mapping):
        raise ValueError("lifecycle.rules must be a mapping of kind globs to rules")

    rules = []
    for pattern, rule in raw_rules.items():
        if not isinstance(pattern, str) or not pattern or pattern != pattern.strip():
            raise ValueError("lifecycle rule globs must be non-empty strings without surrounding whitespace")
        label = f"lifecycle.rules[{pattern!r}]"
        if not isinstance(rule, Mapping) or rule.keys() - {"class", "ttl_seconds", "max_age_seconds"}:
            raise ValueError(f"{label} must be a mapping of class, ttl_seconds and max_age_seconds")
        retention_class = rule.get("class")
        if retention_class not in ("transient", "durable", "cache"):
            raise ValueError(f"{label}.class must be transient, durable or cache")
        durations = {
            name: _duration(rule[name], f"{label}.{name}")
            for name in ("ttl_seconds", "max_age_seconds") if name in rule
        }
        rules.append((pattern, RetentionRule(retention_class, **durations)))
    return LifecyclePolicy(enforce, tuple(rules), idempotency_ttl)
