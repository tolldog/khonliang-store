import pytest

from store.distill.evidence import Page, verify
from store.distill.normalize import fact_normalization
from store.distill.registry import load_profiles


@pytest.mark.parametrize(("kind", "text", "normalized", "precision"), [
    ("money", "two hundred and forty dollars", 240.0, None),
    ("money", "$35", 35.0, None),
    ("money", "forty-two dollars and fifty cents", 42.50, None),
    ("money", "$2,500.05", 2500.05, None),
    ("money", "fifteen hundred dollars", 1500.0, None),
    ("money", "eighteen hundred dollars", 1800.0, None),
    ("money", "Five Hundred ($500) Dollars", 500.0, None),
    ("money", "Forty Dollars ($40.00)", 40.0, None),
    ("money", "one million two hundred thirty-four thousand five hundred and sixty-seven dollars", 1234567.0, None),
    ("date", "the 13th day of October in the year of our Lord one Thousand Eight hundred and Fifty four",
     "1854-10-13", "day"),
    ("date", "17th day of September 1898", "1898-09-17", "day"),
    ("date", "May 8-1902", "1902-05-08", "day"),
    ("date", "the fourth of March 1861", "1861-03-04", "day"),
    ("date", "A.D. 1854", "1854", "year"),
    ("date", "the twenty-first day of July eighteen hundred and fifty-four", "1854-07-21", "day"),
    ("date", "July 1904", "1904-07", "month"),
    ("date", "1904", "1904", "year"),
    ("date", "29 February 1904", "1904-02-29", "day"),
    ("number", "forty acres", 40, None),
    ("number", "twelve hundred acres", 1200, None),
    ("number", "one (1) acre", 1, None),
    ("acres", "forty acres", 40, None),
    ("number", "forty-eight years old", 48, None),
    ("year", "in the year of our Lord one thousand nine hundred and four", 1904, "year"),
])
def test_normalizes_unambiguous_written_facts(kind, text, normalized, precision):
    annotation = fact_normalization(kind, text, text)
    assert annotation["normalized"] == normalized
    assert annotation.get("normalize_precision") == precision
    assert "normalize_reason" not in annotation


@pytest.mark.parametrize(("kind", "text"), [
    ("money", "$20 or $50"),
    ("money", "10 to 20 dollars"),
    ("money", "about $50"),
    ("money", "for a valuable consideration"),
    ("date", "03/04/1904"),
    ("date", "29 February 1900"),
    ("date", "May 8"),
    ("date", "May 1904 and July 1904"),
    ("number", "one (2) acre"),
    ("number", "30–40 acres"),
    ("year", "1904/1905"),
])
def test_does_not_guess_at_ambiguous_or_incomplete_facts(kind, text):
    annotation = fact_normalization(kind, text, text)
    assert annotation["normalized"] is None
    assert annotation["normalize_reason"]


@pytest.mark.parametrize(("kind", "text", "reason"), [
    ("date", "the 13th day of October in the year of our Lord one Thousand Eight hundrcd and Fifty four", "unparsed"),
    ("date", "the 13th day of October eighteen hundred fiftv four", "unparsed"),
    ("number", "one hundred sixtv acres", "unparsed"),
    ("money", "Eighteen hundred dollars, of which $200 paid down", "unparsed"),
    ("date", "this 8th of May 1902, recorded 1903", "ambiguous"),
    ("year", "1S54 recorded 1855", "unparsed"),
    ("year", "1S54; recorded 1855", "unparsed"),
    ("money", "$5 per acre", "ambiguous"),
    ("money", "$100 each", "ambiguous"),
    ("money", "$5 a head", "ambiguous"),
    ("money", "Five Hundred ($501) Dollars", "unparsed"),
    ("money", "Forty Dollars ($40.01)", "unparsed"),
    ("money", "$-50", "unparsed"),
    ("money", "-50 dollars", "unparsed"),
    ("number", "fortyacres", "unparsed"),
    ("date", "March 5, 1750 (O.S.)", "unsupported_calendar"),
    ("year", "1750 Old Style", "unsupported_calendar"),
    ("date", "1499-12-31", "unparsed"),
    ("year", "2101", "unparsed"),
])
def test_refuses_garbled_amounts_and_unsafe_interpretations(kind, text, reason):
    assert fact_normalization(kind, text, text) == {"normalized": None, "normalize_reason": reason}


def test_census_year_and_household_ages_use_distinct_normalizers():
    source = "Enumerated 4 June 1900. Age 67."
    raw = {"date": {"value": "4 June 1900", "evidence": "4 June 1900"},
           "household_rows": [{"age": {"value": "67", "evidence": "Age 67"}}]}
    record, dropped = verify(raw, [Page(1, source)], load_profiles()["census"])
    assert not dropped
    assert record["date"]["normalized"] == 1900
    assert record["date"]["normalize_precision"] == "year"
    assert record["household_rows"][0]["age"]["normalized"] == 67


def test_evidence_fallback_does_not_borrow_text_beyond_the_quote():
    source = "Signed on May 8, 1902. Consideration paid: forty dollars. The tract has one (1) acre."
    raw = {
        "signing_date": {"value": "1902-05-08", "evidence": "Signed on May 8"},
        "consideration": {"value": "the stated amount", "evidence": "consideration paid: FORTY dollars"},
        "acres": {"value": "2 acres", "evidence": "one (1) acre"},
    }
    record, dropped = verify(raw, [Page(1, source)], load_profiles()["deed"])
    assert not dropped
    assert record["signing_date"]["normalized"] is None
    assert record["signing_date"]["value"] == "1902-05-08"
    assert record["signing_date"]["evidence"] == "Signed on May 8"
    assert record["consideration"]["normalized"] == 40.0
    assert record["consideration"]["value"] == "the stated amount"
    assert record["consideration"]["evidence"] == "Consideration paid: forty dollars"
    assert record["acres"]["normalized"] is None
    assert record["acres"]["normalize_reason"] == "value_evidence_mismatch"
