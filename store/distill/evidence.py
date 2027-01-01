"""Verify model evidence and retain exact character offsets in the source."""

from array import array
from dataclasses import dataclass
import re
from typing import Any

from referencing.exceptions import Unresolvable

from store.distill.client import DistillError
from store.distill.normalize import fact_normalization
from store.distill.registry import Profile


_MEANINGFUL_WORD = re.compile(r"[^\W_]{2,}")
_NUMBER = re.compile(r"[+-]?\d+(?:[.,]\d+)*")


@dataclass(frozen=True)
class Page:
    number: int
    text: str
    needs_review: bool = False


def _normalize(text: str) -> str:
    return " ".join(text.casefold().split())


def _mapped(text: str) -> tuple[str, array]:
    offsets = array("I")
    pieces = []
    gap = None
    for offset, char in enumerate(text):
        if char.isspace():
            if pieces and gap is None:
                gap = offset
            continue
        if gap is not None:
            pieces.append(" ")
            offsets.append(gap)
            gap = None
        folded = char.casefold()
        pieces.append(folded)
        for _ in folded:
            offsets.append(offset)
    return "".join(pieces), offsets


def _valid(validator, record):
    try:
        return validator.is_valid(record)
    except Unresolvable:
        raise DistillError("invalid", "distill profile contains an unresolved schema reference") from None


def verify(record: Any, pages: list[Page], profile: Profile) -> tuple[dict, list[dict[str, str]]]:
    if not _valid(profile.model_validator, record):
        raise DistillError("invalid", "dispatcher record does not match the distill profile schema")
    page_index = {}
    dropped = []
    matches = {}

    def walk(node, path):
        if node is None:
            return None
        if isinstance(node, list):
            return [walk(child, f"{path}[{i}]") for i, child in enumerate(node)]
        if not isinstance(node, dict):
            raise DistillError("invalid", "distill record has an unwrapped leaf")
        if "value" not in node or "evidence" not in node:
            return {key: walk(child, f"{path}.{key}" if path else key) for key, child in node.items()}
        if (not path or not isinstance(node["value"], (str, int, float, bool))
                or not isinstance(node["evidence"], str) or node.keys() != {"value", "evidence"}):
            raise DistillError("invalid", "distill record has a malformed evidence leaf")
        needle = _normalize(node["evidence"])
        if needle not in matches:
            matches[needle] = locate(needle) if needle else None
        match = matches[needle]
        if match is None:
            dropped.append({"path": path, "reason": "evidence_not_found"})
            return None
        page, start, end = match
        quote = page.text[start:end]
        if profile.value_rules:
            value, evidence = (" ".join(str(part).split()) for part in (node["value"], quote))
            if any(pattern.search(value) and not required.search(evidence)
                   for pattern, required in profile.value_rules):
                dropped.append({"path": path, "reason": "value_rule_mismatch"})
                return None
        return {"value": node["value"], "evidence": quote, "span": {"page": page.number, "start": start, "end": end}}

    def locate(needle):
        number = _NUMBER.fullmatch(needle) is not None
        if not number and not _MEANINGFUL_WORD.search(needle):
            return None
        for page in pages:
            if page.number not in page_index:
                page_index[page.number] = _mapped(page.text)
            normalized, offsets = page_index[page.number]
            pos = normalized.find(needle)
            while pos >= 0:
                start, end = offsets[pos], offsets[pos + len(needle) - 1] + 1
                # Do not accept only part of a case-folded character (e.g. ß -> ss).
                if ((pos == 0 or offsets[pos - 1] != start)
                        and (pos + len(needle) == len(offsets) or offsets[pos + len(needle)] != end - 1)
                        and _word_bounds(page.text, start, end, number)
                        and (number or _MEANINGFUL_WORD.search(page.text, start, end))):
                    return page, start, end
                pos = normalized.find(needle, pos + 1)
        return None

    verified = walk(record, "")
    if not _valid(profile.validator, verified):
        raise DistillError("invalid", "verified record does not match the distill profile schema")
    if profile.normalizers:
        for path, fact in facts(verified):
            if kind := profile.normalizers.get(path):
                fact.update(fact_normalization(kind, fact["value"], fact["evidence"]))
    return verified, dropped


def _word_bounds(text, start, end, number):
    if ((start and text[start - 1].isalnum()) or (end < len(text) and text[end].isalnum())):
        return False
    if number:
        # A sign, thousands separator, or decimal point can be part of the number.
        return not ((start >= 2 and text[start - 1] in ",." and text[start - 2].isdecimal())
                    or (end + 1 < len(text) and text[end] in ",." and text[end + 1].isdecimal())
                    or (start and text[start - 1] in "+-" and (start == 1 or not text[start - 2].isalnum())))
    return True


def facts(node, path=""):
    """Yield verified leaves, with a dotted path shared by all array members."""
    if isinstance(node, dict):
        if "value" in node and "span" in node and isinstance(node["span"], dict) and "page" in node["span"]:
            yield path, node
        else:
            for key, child in node.items():
                yield from facts(child, f"{path}.{key}" if path else key)
    elif isinstance(node, list):
        for child in node:
            yield from facts(child, path)


def digest(record: dict) -> str:
    pieces = []
    length = len("The source records .")
    for path, leaf in facts(record):
        value = " ".join(str(leaf["value"]).split())
        item = f"{path.rsplit('.', 1)[-1].replace('_', ' ')}: {value}"
        cost = len(item) + (2 if pieces else 0)
        if length + cost > 600:
            if not pieces:
                pieces.append(item[:600 - length - 1].rstrip() + "…")
            break
        pieces.append(item)
        length += cost
    return "The source records " + "; ".join(pieces) + "." if pieces else "No fields could be verified."
