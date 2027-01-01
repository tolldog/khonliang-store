"""Review item and field-schema contracts."""

from __future__ import annotations

import json
import math
import re

from jsonschema import Draft202012Validator, SchemaError

OCR_OWNER = "store-ocr"
OCR_PREFIX = "ocr_review_"
ACTIONS = {"confirm": "confirmed", "reject": "rejected", "edit": "edited", "defer": "deferred"}
OPEN = {"pending", "deferred"}
BANDS = ("low", "medium", "high")
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}")


class Invalid(ValueError):
    pass


class Stale(Invalid):
    def __init__(self, current):
        super().__init__("The item changed since it was shown. Review its current state before deciding.")
        self.current = current


def band(confidence):
    return BANDS[0 if confidence < 0.5 else 1 if confidence < 0.8 else 2]


def identifier(value, name):
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise Invalid(f"Invalid {name}")
    return value


def dump(value):
    try:
        return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise Invalid("Expected finite JSON data") from exc


def _check_schema(schema):
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise Invalid("Invalid field_schema") from exc
    # Only traverse schema-bearing keywords. Property names and literal
    # instance data (e.g. defaults and enum values) are not schema keywords.
    nodes = [schema]
    while nodes:
        node = nodes.pop()
        if not isinstance(node, dict):
            continue
        if node.keys() & {"$ref", "$dynamicRef", "$schema", "pattern", "patternProperties"}:
            raise Invalid("References, custom dialects and regex are not supported in field_schema")
        for key in ("$defs", "definitions", "properties", "dependentSchemas"):
            nodes.extend(node.get(key, {}).values())
        for key in ("allOf", "anyOf", "oneOf", "prefixItems"):
            nodes.extend(node.get(key, ()))
        for key in ("items", "contains", "additionalProperties", "unevaluatedProperties",
                    "unevaluatedItems", "propertyNames", "not", "if", "then", "else", "contentSchema"):
            if key in node:
                nodes.append(node[key])


def check_edit(item, patch):
    schema = item.get("field_schema")
    if not isinstance(patch, dict) or not patch or not schema or patch.keys() - schema["properties"].keys():
        raise Invalid("An edit must supply at least one editable field and no other fields")
    fields = item["fields"] | patch
    values = {key: fields[key] for key in schema["properties"] if key in fields}
    dump(values)
    if not Draft202012Validator(schema).is_valid(values):
        raise Invalid("Edited fields do not satisfy the item's field schema")


def validate(item):
    if not isinstance(item, dict):
        raise Invalid("Each review item must be an object")
    fields = ("item_id", "owner_agent", "kind", "title", "confidence", "status", "summary", "fields", "sources",
              "actions", "created_at")
    if set(fields) - item.keys() or item.keys() - {*fields, "field_schema", "expected_version", "sensitivity"}:
        raise Invalid("Review item is missing required fields or contains unknown fields")
    for key in ("item_id", "owner_agent", "kind", "status"):
        identifier(item[key], key)
    if item["owner_agent"] == OCR_OWNER or item["item_id"].startswith(OCR_PREFIX):
        raise Invalid("The store OCR owner and item prefix are reserved")
    if not isinstance(item["title"], str) or not item["title"].strip() or not isinstance(item["summary"], str):
        raise Invalid("Expected a nonempty title and a text summary")
    score = item["confidence"]
    if type(score) not in (int, float) or not 0 <= score <= 1:
        raise Invalid("confidence must be between 0 and 1")
    created = item["created_at"]
    if type(created) not in (int, float) or not 0 <= created <= 253402300799 or not math.isfinite(created):
        raise Invalid("created_at must be UTC epoch seconds")
    version = item.get("expected_version")
    if "expected_version" in item and (type(version) is not int or version < 1):
        raise Invalid("expected_version must be a positive integer")
    if not isinstance(item["fields"], dict):
        raise Invalid("fields must be an object")
    if not isinstance(item["sources"], list) or not all(isinstance(s, str) and s for s in item["sources"]):
        raise Invalid("sources must be a list of blob IDs, artifact IDs, or HTTP(S) URLs")
    actions = item["actions"]
    if (not isinstance(actions, list) or any(not isinstance(a, str) or a not in ACTIONS for a in actions)
            or len(set(actions)) != len(actions)):
        raise Invalid("actions must be a unique subset of confirm, reject, edit, defer")
    sensitivity = item.get("sensitivity", "private")
    if sensitivity not in ("public", "private"):
        raise Invalid("sensitivity must be public or private")
    payload = {k: v for k, v in item.items() if k != "expected_version"}
    payload["sensitivity"] = sensitivity
    encoded = dump(payload)
    if len(encoded.encode("utf-8")) > 256_000:
        raise Invalid("Review item exceeds 256 KB")
    schema = item.get("field_schema")
    if "field_schema" in item:
        if (not isinstance(schema, dict) or schema.get("type") != "object"
                or not isinstance(schema.get("properties"), dict) or not schema["properties"]
                or any(not isinstance(key, str) or not key for key in schema["properties"])):
            raise Invalid("field_schema must describe an object with named editable properties")
        _check_schema(schema)
    elif "edit" in actions:
        raise Invalid("Edit actions require a field_schema")
    return payload, encoded, version
