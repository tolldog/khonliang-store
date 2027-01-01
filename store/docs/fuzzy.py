"""Plain-text OCR search expansions; each variant makes one substitution."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

from .retrieve import DocumentResponseError

_MAX_VARIANTS = 64
_MAX_TERMS = 16
_WORD = re.compile(r"[^\W_]+")
# FTS5 folds case, so I/O/S/B are represented by their lowercase forms here.
_CONFUSIONS = (
    ("a", "o", "e", "u", "i"), ("rn", "m"), ("cl", "d"), ("li", "h"), ("il", "h"),
    ("u", "n"), ("c", "e"), ("1", "l", "i"), ("0", "o"), ("5", "s"), ("8", "b"),
)
_SUBSTITUTIONS: dict[str, tuple[str, ...]] = {}
for _group in _CONFUSIONS:
    for _source in _group:
        _SUBSTITUTIONS[_source] = (*_SUBSTITUTIONS.get(_source, ()), *(v for v in _group if v != _source))


def _variants(term: str) -> tuple[str, ...]:
    """Return at most 64 single substitutions, not including the original term."""
    if len(term) < 3:
        return ()
    variants: dict[str, None] = {}
    for index in range(len(term)):
        for length in (1, 2):
            for replacement in _SUBSTITUTIONS.get(term[index:index + length], ()):
                variant = term[:index] + replacement + term[index + length:]
                if variant != term:
                    variants[variant] = None
                    if len(variants) == _MAX_VARIANTS:
                        return tuple(variants)
            if index + length == len(term):
                break
    return tuple(variants)


def _quoted(term: str) -> str:
    return '"' + term.replace('"', '""') + '"'


def _key(term: str) -> str:
    # Match unicode61's case folding and common Latin diacritic folding for
    # display lookup. Ranking and matching themselves use FTS's tokenizer.
    return ''.join(c for c in unicodedata.normalize('NFD', term.lower()) if not unicodedata.combining(c))


@dataclass(frozen=True, slots=True)
class FuzzyQuery:
    match: str
    groups: tuple[str, ...]
    exact: tuple[str, ...]
    term_map: dict[str, list[tuple[int, bool]]]

    @classmethod
    def parse(cls, query: str) -> FuzzyQuery:
        # Fold like unicode61 so accented query words still get OCR variants.
        terms = tuple(dict.fromkeys(map(_key, _WORD.findall(unicodedata.normalize("NFC", query)))))
        if not 1 <= len(terms) <= _MAX_TERMS:
            raise DocumentResponseError("invalid", f"fuzzy search requires 1–{_MAX_TERMS} distinct plain-text terms")
        groups = []
        term_map: dict[str, list[tuple[int, bool]]] = {}
        all_terms: dict[str, None] = {}
        for index, term in enumerate(terms):
            candidates = (term, *_variants(term))
            groups.append(" OR ".join(map(_quoted, candidates)))
            all_terms.update(dict.fromkeys(candidates))
            for rank, candidate in enumerate(candidates):
                term_map.setdefault(_key(candidate), []).append((index, rank == 0))
        return cls(" OR ".join(map(_quoted, all_terms)), tuple(groups), tuple(map(_quoted, terms)), term_map)

    def describe(self, heading: str, body: str, *, openings: re.Pattern[str], coverage: int, exact: int) -> dict:
        """Pick one FTS-highlighted surface spelling per term, preferring exact spellings."""
        size = len(self.groups)
        matched: list[str | None] = [None] * size
        perfect = set()
        filled = 0
        # Fall back to observed FTS tokens if a tokenizer normalization is not
        # mirrored by the display lookup above.
        fallback: dict[str, None] = {}
        for text in (heading, body):
            for match in openings.finditer(text):
                word = match[1]
                if len(fallback) < size:
                    fallback[word] = None
                for index, is_exact in self.term_map.get(_key(word), ()):
                    if matched[index] is None:
                        filled += 1
                    if matched[index] is None or is_exact and index not in perfect:
                        matched[index] = word
                        if is_exact:
                            perfect.add(index)
                if filled >= coverage and len(perfect) >= exact:
                    break
            if filled >= coverage and len(perfect) >= exact:
                break
        words = list(dict.fromkeys(word for word in matched if word is not None))
        if filled < coverage:
            words = list(dict.fromkeys((*words, *fallback)))[:coverage]
        return {"match": "exact" if exact == coverage else "ocr_variant", "matched_terms": words}
