"""Conservative parsing of numbers and calendar dates in verified fact quotes."""

from calendar import monthrange
from decimal import Decimal
import re

NORMALIZERS = frozenset({"money", "date", "number", "acres", "year"})

_SMALL = dict(zip("zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen "
                  "fifteen sixteen seventeen eighteen nineteen".split(), range(20)))
_TENS = dict(zip("twenty thirty forty fifty sixty seventy eighty ninety".split(), range(20, 100, 10)))
_SCALES = {"million": 1_000_000, "thousand": 1_000}
_ORDINALS = dict(zip("first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth "
                     "thirteenth fourteenth fifteenth sixteenth seventeenth eighteenth nineteenth "
                     "twentieth thirtieth".split(),
                     (*tuple(_SMALL)[1:], "twenty", "thirty")))
_MONTHS = dict(zip("january february march april may june july august september october november december".split(),
                   range(1, 13)))
_MONTHS.update({name[:3]: number for name, number in _MONTHS.copy().items()})
_MONTHS["sept"] = 9
_MONTH = re.compile(r"\b(?:" + "|".join(_MONTHS) + r")\b\.?", re.ASCII)
_YEAR_PREFIX = re.compile(r"^(?:in\s+)?(?:the\s+)?year(?:\s+of\s+our\s+lord)?\s+")
_ISO = re.compile(r"([0-9]{4})(?:-([0-9]{2})(?:-([0-9]{2}))?)?")
_NUMERIC_DATE = re.compile(r"([0-9]{1,2})([/.-])([0-9]{1,2})\2([0-9]{4})")
_DECIMAL = re.compile(r"[+-]?(?:(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?|\.[0-9]+)")
_DOLLARS = re.compile(r"(.+?)\s+dollars?(?:\s+(?:and\s+)?(.+?)\s+cents?)?")
_DOLLAR_PAIR = re.compile(r"([^()]+?)\s*\((\$[^()]+)\)(\s+dollars?)?")
_COUNT_UNIT = re.compile(r"\b(?:acres?|years?(?:\s+old)?|yrs?\.?)\Z")
_TOKEN = re.compile(r"[^\W_]+(?:[.,][0-9]+)*|[^\s]")
_ORDINAL_DIGITS = re.compile(r"([0-9]{1,2})(st|nd|rd|th)")
_UNCERTAIN = re.compile(r"\b(?:about|approx(?:imately)?|ca|circa|between|either|or|roughly|at least|at most|"
                        r"more than|less than|estimated|per|each|a head)\b|[?~±]")
_AD = re.compile(r"\ba\.?\s*d\.?(?!\w)")
_OLD_STYLE = re.compile(r"\b(?:o\.?\s*s\.?|old style|julian)(?!\w)")
_DASHES = str.maketrans({"–": " - ", "—": " - ", "−": "-", "‐": "-", "‑": "-", "&": " and "})
_NUMBER_WORDS = _SMALL.keys() | _TENS.keys() | _SCALES.keys() | {"hundred"}
_PRECISION = {4: "year", 7: "month", 10: "day"}


def _small(words):
    if len(words) == 1:
        return _SMALL.get(words[0], _TENS.get(words[0]))
    if len(words) == 2 and words[0] in _TENS and 1 <= _SMALL.get(words[1], 0) <= 9:
        return _TENS[words[0]] + _SMALL[words[1]]
    return None


def _hundreds(words):
    if len(words) >= 2 and words[1] == "hundred" and (lead := _SMALL.get(words[0], 0)):
        rest = words[2:]
        if not rest:
            return lead * 100
        remainder = _small(rest[1:] if rest[0] == "and" else rest)
        if remainder:
            return lead * 100 + remainder
        return None
    return _small(words)


def _written(text):
    words = re.sub(r"\ba (?=hundred\b|thousand\b|million\b)", "one ", text)
    words = re.sub(r"(?<=[a-z])-(?=[a-z])", " ", words).split()
    total, start, last_scale = 0, 0, 1_000_000_000
    for i, word in enumerate(words):
        if word not in _SCALES:
            continue
        scale = _SCALES[word]
        lead_start = start + 1 if start < i and start and words[start] == "and" else start
        lead = _hundreds(words[lead_start:i])
        if not lead or lead >= 1000 or scale >= last_scale:
            return None
        total += lead * scale
        start, last_scale = i + 1, scale
    rest = words[start:]
    if not rest:
        return total or None
    if start and rest[0] == "and":
        rest = rest[1:]
    remainder = _hundreds(rest)
    if remainder is None or (start and not remainder):
        return None
    return total + remainder


def _scalar(text):
    text = text.strip()
    if _DECIMAL.fullmatch(text) and len(text) <= 25:
        return Decimal(text.replace(",", ""))
    return _written(text)


def _number(text):
    text = _COUNT_UNIT.sub("", text).strip()
    pair = re.fullmatch(r"(.+?)\s*\((.+)\)", text)
    if pair:
        left, right = map(_scalar, pair.groups())
        return left if left is not None and left == right else None
    return _scalar(text)


def _money(text, *, bare=False):
    if match := _DOLLAR_PAIR.fullmatch(text):
        stated = _money(match[1] + (match[3] or ""), bare=True)
        repeated = _money(match[2])
        return stated if stated is not None and stated == repeated else None
    if text.startswith("$"):
        amount = _scalar(text[1:])
    elif match := _DOLLARS.fullmatch(text):
        amount = _scalar(match[1])
        if match[2] is not None:
            cents = _scalar(match[2])
            if (amount is None or amount < 0 or amount % 1 or cents is None or cents % 1 or not 0 <= cents < 100):
                return None
            amount += Decimal(cents) / 100
    elif text.endswith((" cent", " cents")):
        cents = _scalar(text.rsplit(None, 1)[0])
        return Decimal(cents) / 100 if cents is not None and cents % 1 == 0 and cents >= 0 else None
    else:
        amount = _number(text) if bare else None
    return amount if amount is not None and amount >= 0 and amount * 100 % 1 == 0 else None


def _year(text):
    text = _YEAR_PREFIX.sub("", text.strip())
    year = int(text) if re.fullmatch(r"[0-9]{4}", text) else _written(text)
    return year if year and year <= 9999 else None


def _day(text):
    text = text.removeprefix("the ").removeprefix("this ").removesuffix(" of").removesuffix(" day").strip()
    if match := _ORDINAL_DIGITS.fullmatch(text):
        day = int(match[1])
        suffix = "th" if 11 <= day % 100 <= 13 else {1: "st", 2: "nd", 3: "rd"}.get(day % 10, "th")
        return day if suffix == match[2] else None
    if re.fullmatch(r"[0-9]{1,2}", text):
        return int(text)
    words = text.replace("-", " ").split()
    if words and words[-1] in _ORDINALS:
        words[-1] = _ORDINALS[words[-1]]
    return _small(words)


def _iso(year, month=None, day=None):
    if year is None or (month is not None and not 1 <= month <= 12):
        return None
    if day is not None and not 1 <= day <= monthrange(year, month)[1]:
        return None
    return f"{year:04}" + (f"-{month:02}" if month is not None else "") + (f"-{day:02}" if day is not None else "")


def _calendar(text):
    if match := _ISO.fullmatch(text):
        year, month, day = (None if part is None else int(part) for part in match.groups())
        return _iso(year or None, month, day)
    if match := _NUMERIC_DATE.fullmatch(text):
        first, second, year = map(int, (match[1], match[3], match[4]))
        if first > 12 or second > 12 or first == second:
            month, day = sorted((first, second))
            return _iso(year or None, month, day)
        return None
    month = _MONTH.search(text)
    if month is None:
        return _iso(_year(text))
    number = _MONTHS[month[0].rstrip(".")]
    left = text[:month.start()].strip()
    right = text[month.end():].strip(" ,")
    if left and left != "the":
        day = _day(left)
        return _iso(_year(right), number, day) if day is not None else None
    if year := _year(right.removeprefix("of ")):
        return _iso(year, number)
    # A dash may separate a numeric day from the year (e.g. May 8-1902).
    right = re.sub(r"(?<=[0-9])-(?=[0-9]{4}\b)", " ", right)
    candidates = set()
    for sep in re.finditer(r"[\s,]+", right):
        day = _day(right[:sep.start()])
        if day is not None and (candidate := _iso(_year(right[sep.end():]), number, day)):
            candidates.add(candidate)
    return next(iter(candidates)) if len(candidates) == 1 else None


def _parse(kind, text, *, bare=False):
    if kind in {"date", "year"}:
        value = _calendar(text)
        if value is None or not 1500 <= (year := int(value[:4])) <= 2100:
            return None
        return year if kind == "year" else value
    if kind == "money":
        return _money(text, bare=bare)
    return _number(text)


def _clean(text):
    return " ".join(text.casefold().translate(_DASHES).split()).rstrip(" .,:;").lstrip(" ,:;")


def _quoted(kind, text):
    """Find values in runs of relevant tokens; never parse a fragment of a run."""
    if (whole := _parse(kind, text, bare=True)) is not None:
        return {whole}
    date_kind = kind in {"date", "year"}
    connectors = {"the", "day", "of", "in", "year", "our", "lord"} if date_kind else set()
    number_words = _NUMBER_WORDS | _ORDINALS.keys() if date_kind else _NUMBER_WORDS
    words = number_words | connectors | {"a", "and", "to", "through"}
    if date_kind:
        words |= _MONTHS.keys()
    elif kind == "money":
        words |= {"dollar", "dollars", "cent", "cents"}
    else:
        words |= {"acre", "acres", "year", "years", "yr", "yrs", "old"}
    punctuation = {"-", "+", "/", "."} | ({"$", "(", ")"} if not date_kind else set())
    start = end = None
    has_number = False
    candidates = set()

    def consume(next_word=""):
        if not has_number:
            return True
        fragment = text[start:end]
        if next_word.isalpha() and not fragment.endswith((".", ",")):
            # An unknown word after a numeric run might be a garbled continuation.
            return False
        fragment = fragment.rstrip(" .,")
        fragment = re.sub(r"^(?:to|through)\s+|\s+(?:to|through)$", "", fragment)
        if date_kind:
            fragment = re.sub(r"^(?:in|of|the)\s+", "", fragment)
            fragment = re.sub(r"\s+(?:in|of|the)$", "", fragment)
        value = _parse(kind, fragment)
        if value is None:
            return False
        candidates.add(value)
        return True

    for token in _TOKEN.finditer(text):
        word = token[0]
        # Include garbled digit strings such as 1S54, so a valid second number
        # cannot mask an earlier run that we could not interpret.
        numeric = word in number_words or any(char.isdecimal() for char in word)
        comma_in_date = date_kind and word == "," and start is not None
        if numeric or word in words or word in punctuation or comma_in_date:
            if start is None:
                start = token.start()
            end = token.end()
            has_number |= numeric
        else:
            if not consume(word):
                return set()
            start = end = None
            has_number = False
    return candidates if consume() else set()


def fact_normalization(kind, value, quote):
    """Return an annotation supported entirely by the exact evidence quote."""
    evidence = _clean(quote)
    text = _clean(str(value))
    if _UNCERTAIN.search(evidence) or _UNCERTAIN.search(text):
        return {"normalized": None, "normalize_reason": "ambiguous"}
    if kind in {"date", "year"}:
        if _OLD_STYLE.search(evidence) or _OLD_STYLE.search(text):
            return {"normalized": None, "normalize_reason": "unsupported_calendar"}
        evidence = _AD.sub(" ", evidence).strip()
        text = _AD.sub(" ", text).strip()
    candidates = _quoted(kind, evidence)
    if len(candidates) != 1:
        return {"normalized": None, "normalize_reason": "ambiguous" if candidates else "unparsed"}
    normalized = next(iter(candidates))
    expected = _parse(kind, text, bare=True)
    if expected is not None and expected != normalized and not (
        kind == "date" and (normalized.startswith(expected + "-") or expected.startswith(normalized + "-"))
    ):
        return {"normalized": None, "normalize_reason": "value_evidence_mismatch"}
    if kind == "date":
        return {"normalized": normalized, "normalize_precision": _PRECISION[len(normalized)]}
    if kind == "year":
        return {"normalized": normalized, "normalize_precision": "year"}
    if kind == "money":
        return {"normalized": float(normalized)}
    return {"normalized": int(normalized) if normalized % 1 == 0 else float(normalized)}


def date_bounds(text):
    """Validate an ISO date at day, month or year precision and return inclusive bounds."""
    if not _ISO.fullmatch(text) or _calendar(text) is None:
        return None
    if len(text) == 10:
        return text, text
    if len(text) == 4:
        return f"{text}-01-01", f"{text}-12-31"
    year, month = map(int, text.split("-"))
    return f"{text}-01", f"{text}-{monthrange(year, month)[1]:02}"
