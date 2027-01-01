"""Read built-in and site-local versioned extraction profiles."""

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
import re

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing.exceptions import Unresolvable
import yaml

from store.distill.client import DistillError
from store.distill.normalize import NORMALIZERS


@dataclass(frozen=True)
class Profile:
    name: str
    version: str | int
    description: str
    classify_hints: tuple[re.Pattern, ...]
    model_schema: dict
    model_validator: Draft202012Validator
    validator: Draft202012Validator
    prompt: str
    examples: list[dict]
    value_rules: tuple[tuple[re.Pattern, re.Pattern], ...]
    normalizers: dict[str, str]


@lru_cache(maxsize=1)
def _builtin_profiles() -> dict[str, Profile]:
    standard = {}
    _read_directory(Path(__file__).with_name("profiles"), standard, external=False)
    return standard


def load_profiles(profile_dirs=()) -> dict[str, Profile]:
    profiles = _builtin_profiles()
    if profile_dirs:
        profiles = profiles.copy()
        for directory in profile_dirs:
            _read_directory(directory, profiles, external=True)
    return profiles


def _read_directory(directory, profiles, *, external):
    if not directory.is_dir():
        raise DistillError("invalid", f"distill profile directory not found: {directory}")
    for path in sorted((*directory.glob("*.yaml"), *directory.glob("*.yml"))):
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
            profile = _parse_profile(data)
            if profile.name in profiles and (not external or data.get("override") is not True):
                raise ValueError("duplicate profile; an external replacement requires override: true")
        except (OSError, ValueError, SchemaError, Unresolvable, re.error, yaml.YAMLError) as exc:
            reason = str(exc) if type(exc) is ValueError else type(exc).__name__
            raise DistillError("invalid", f"invalid distill profile {path.name}: {reason}") from None
        profiles[profile.name] = profile


def _model_schema(node, *, require_all=True):
    """Project source facts without spans; the generation grammar visits every field."""
    if isinstance(node, list):
        return [_model_schema(child, require_all=require_all) for child in node]
    if not isinstance(node, dict):
        return node
    for key in ("$ref", "$dynamicRef", "$recursiveRef"):
        if isinstance(node.get(key), str) and not node[key].startswith("#"):
            raise ValueError("schema references must be local fragments")
    projected = {key: _model_schema(child, require_all=require_all) for key, child in node.items()}
    if isinstance(node.get("normalize"), str):
        projected.pop("normalize")
    props = projected.get("properties")
    if isinstance(props, dict):
        if {"value", "evidence"} <= props.keys():
            props.pop("span", None)
            if "required" in projected:
                projected["required"] = [key for key in projected["required"] if key != "span"]
        elif require_all:
            projected["required"] = list(props)
    return projected


def _field_normalizers(schema, path=""):
    # Array elements share the field path used by the catalog.
    if "normalize" in schema:
        kind = schema["normalize"]
        if not path or not isinstance(kind, str) or kind not in NORMALIZERS:
            raise ValueError(f"invalid normalizer at {path or 'schema root'}")
        yield path, kind
    for name, child in schema.get("properties", {}).items():
        if isinstance(child, dict):
            yield from _field_normalizers(child, f"{path}.{name}" if path else name)
    items = schema.get("items")
    if isinstance(items, dict):
        yield from _field_normalizers(items, path)


def _parse_profile(data) -> Profile:
    if not isinstance(data, dict):
        raise ValueError("profile must be a mapping")
    name, version = data.get("name"), data.get("version")
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", name) or name in {"auto", "brief"}:
        raise ValueError("invalid profile name")
    if not (type(version) is int and version > 0 or isinstance(version, str) and version.strip()):
        raise ValueError("version must be a positive integer or a nonempty string")
    for key in ("description", "prompt"):
        if not isinstance(data.get(key), str) or not data[key].strip():
            raise ValueError(f"{key} must be a nonempty string")
    hints = data.get("classify_hints")
    if not isinstance(hints, list) or any(not isinstance(h, str) or not h.strip() for h in hints):
        raise ValueError("classify_hints must be an array of keywords or regex strings")
    compiled = tuple(re.compile(h[3:] if h.startswith("re:") else rf"(?<!\w){re.escape(h)}(?!\w)", re.I)
                     for h in hints)
    schema = data.get("schema")
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise ValueError("schema must describe an object")
    Draft202012Validator.check_schema(schema)
    model_schema = _model_schema(schema)
    # Requiring every field guides generation, not the persisted record or
    # the profile's concise examples, which may show only supported facts.
    model_validator = Draft202012Validator(_model_schema(schema, require_all=False))
    validator = Draft202012Validator(schema)
    examples = data.get("examples")
    if (not isinstance(examples, list) or not examples or any(
        not isinstance(example, dict) or not isinstance(example.get("text"), str)
        or not model_validator.is_valid(example.get("output")) for example in examples
    )):
        raise ValueError("examples must contain text and schema-valid output")
    rules = data.get("value_rules", [])
    keys = ("value_pattern", "evidence_must_match")
    if not isinstance(rules, list) or any(
        not isinstance(rule, dict) or rule.keys() != set(keys)
        or any(not isinstance(rule[key], str) or not rule[key].strip() for key in keys)
        for rule in rules
    ):
        raise ValueError("value_rules must be an array of value_pattern/evidence_must_match regex pairs")
    value_rules = tuple((re.compile(rule[keys[0]], re.I), re.compile(rule[keys[1]], re.I)) for rule in rules)
    return Profile(name, version, data["description"], compiled, model_schema, model_validator,
                   validator, data["prompt"], examples, value_rules, dict(_field_normalizers(schema)))
