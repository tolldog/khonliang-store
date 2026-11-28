import pytest

from store.lifecycle import parse_policy


def test_first_matching_glob_wins_and_unknown_or_stored_durable_classes_are_retained():
    policy = parse_policy({"rules": {
        "telemetry.saved": {"class": "durable"},
        "telemetry.*": {"class": "transient", "ttl_seconds": 12.5, "max_age_seconds": 60},
        "cache.?": {"class": "cache"},
    }})
    assert policy.enforce is False
    assert policy.rule_for("telemetry.saved").retention_class == "durable"
    rule = policy.rule_for("telemetry.events")
    assert (rule.retention_class, rule.ttl_seconds, rule.max_age_seconds) == ("transient", 12.5, 60)
    assert policy.rule_for("telemetry.events", "durable").retention_class == "durable"
    assert policy.rule_for("telemetry.events", "unrecognized").retention_class == "durable"
    assert policy.rule_for("Telemetry.events", "transient").retention_class == "durable"
    assert policy.rule_for("cache.x").retention_class == "cache"
    assert parse_policy().rule_for("cache.x").retention_class == "durable"
    assert parse_policy({"enforce": True}).enforce is True


@pytest.mark.parametrize("section", [
    False, {"enforce": "true"}, {"enforce": 1}, {"rules": []}, {"rule": {}},
    {"rules": {"": {"class": "cache"}}}, {"rules": {1: {"class": "cache"}}},
    {"rules": {"*": {"class": "unknown"}}}, {"rules": {"*": "cache"}},
    {"rules": {"*": {"class": "cache", "ttl": 1}}},
])
def test_malformed_policy_is_rejected(section):
    with pytest.raises(ValueError):
        parse_policy(section)


@pytest.mark.parametrize("value", [False, 0, -1, "10", None, float("inf"), float("nan"), 10 ** 1000])
@pytest.mark.parametrize("name", ["ttl_seconds", "max_age_seconds"])
def test_invalid_duration_is_rejected(name, value):
    with pytest.raises(ValueError, match=rf"\.{name}"):
        parse_policy({"rules": {"*": {"class": "cache", name: value}}})


def test_idempotency_key_retention_defaults_to_and_cannot_go_below_24_hours():
    assert parse_policy().idempotency_ttl_seconds == 86_400
    assert parse_policy({"idempotency_ttl_seconds": 172_800}).idempotency_ttl_seconds == 172_800
    with pytest.raises(ValueError, match="at least 24 hours"):
        parse_policy({"idempotency_ttl_seconds": 86_399})
