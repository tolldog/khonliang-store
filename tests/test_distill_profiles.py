import pytest
from jsonschema import Draft202012Validator

from store.distill.client import DistillError, loopback_endpoint
from store.distill.evidence import Page, digest, verify
from store.distill.registry import load_profiles


def test_builtin_examples_are_grounded_in_their_synthetic_sources():
    profiles = load_profiles()
    assert set(profiles) == {"deed", "will", "probate_estate", "court_case", "obituary_funeral", "military",
                             "census", "county_history_bio", "directory_atlas", "map_plat", "generic"}
    for profile in profiles.values():
        assert profile.version == {"military": 4, "deed": 4, "will": 3, "probate_estate": 3,
                                   "obituary_funeral": 3, "census": 3}.get(profile.name, 2)
        for example in profile.examples:
            _, dropped = verify(example["output"], [Page(1, example["text"])], profile)
            assert dropped == [], profile.name


def test_model_schema_requires_nested_fields_but_accepts_null_facts():
    schema = load_profiles()["military"].model_schema
    validator = Draft202012Validator(schema)
    record = {
        key: (None if "$ref" in field else [] if field.get("type") == "array" else dict.fromkeys(field["properties"]))
        for key, field in schema["properties"].items()
    }
    record["decorations_awards"] = [{"name": {"value": "Good Conduct Medal", "evidence": "GCM"},
                                     "count": None, "theater_ribbon": None}]
    assert validator.is_valid(record)
    assert not validator.is_valid({key: value for key, value in record.items() if key != "name"})
    assert not validator.is_valid({**record, "decorations_awards": [{"name": None, "count": None}]})
    assert not validator.is_valid({**record, "separation": {"date": None, "place": None}})


def test_military_service_bio_preserves_evidenced_person_and_service_context():
    profile = load_profiles()["military"]
    source = (
        "Ruth Alder of Fern Bend lived in Port Glen. Her parents were Dora Alder and Sam Alder. "
        "Her spouse was Noel Venn. She attended Willow High School. She entered service in May 1943, "
        "trained at Camp Harbor, and served as a sergeant in the Pacific Theater."
    )

    def fact(text):
        return {"value": text, "evidence": text}

    raw = {
        "name": fact("Ruth Alder"), "parents": [fact("Dora Alder"), fact("Sam Alder")],
        "spouse": fact("Noel Venn"), "education": [fact("Willow High School")],
        "residence": fact("Port Glen"), "hometown": fact("Fern Bend"), "entry_date": fact("May 1943"),
        "training_locations": [fact("Camp Harbor")], "rank": [fact("sergeant")], "theater": [fact("Pacific Theater")],
    }
    checked, dropped = verify(raw, [Page(2, source)], profile)
    assert not dropped
    assert checked["parents"][1]["value"] == "Sam Alder"
    assert checked["entry_date"]["value"] == "May 1943" and "enlistment" not in checked
    assert checked["entry_date"]["normalized"] == "1943-05"
    assert checked["entry_date"]["normalize_precision"] == "month"
    start = source.index("Camp Harbor")
    assert checked["training_locations"][0] == {
        **fact("Camp Harbor"), "span": {"page": 2, "start": start, "end": start + len("Camp Harbor")},
    }


def test_whitespace_case_offsets_unicode_and_page_boundaries():
    profile = load_profiles()["generic"]
    raw = {"people": [{"value": "Straße", "evidence": " STRASSE jr. "},
                      {"value": "Made Up", "evidence": "End Start"}],
           "places": [{"value": "Imaginary", "evidence": "XyZ Hall"}]}
    text = "  Straße\n\tJr. End"
    checked, dropped = verify(raw, [Page(3, text), Page(5, "Start XyZ-Hall")], profile)
    assert checked == {"people": [{"value": "Straße", "evidence": "Straße\n\tJr.",
                                   "span": {"page": 3, "start": 2, "end": text.index(" End")}}, None],
                       "places": [None]}
    assert dropped == [{"path": path, "reason": "evidence_not_found"} for path in ("people[1]", "places[0]")]
    assert "Straße" in digest(checked) and "Made Up" not in digest(checked) and "Imaginary" not in digest(checked)
    checked, dropped = verify({"people": [{"value": "X", "evidence": "s"}]}, [Page(1, "ß")], profile)
    assert checked["people"] == [None] and dropped == [{"path": "people[0]", "reason": "evidence_not_found"}]


@pytest.mark.parametrize(("source", "quote"), [("Japan", "ap"), ("R", "r"), ("1914", "1"), ("1,200", "1")])
def test_short_or_partial_evidence_does_not_ground_an_unrelated_value(source, quote):
    profile = load_profiles()["generic"]
    raw = {"places": [{"value": "Cedar Hill", "evidence": quote}]}
    checked, dropped = verify(raw, [Page(1, source)], profile)
    assert checked == {"places": [None]}
    assert dropped == [{"path": "places[0]", "reason": "evidence_not_found"}]


def test_whole_single_digit_evidence_is_allowed_and_uses_correct_occurrence():
    profile = load_profiles()["deed"]
    raw = {"book": {"value": "1", "evidence": "1"}}
    checked, dropped = verify(raw, [Page(7, "In 1914, Book 1 was filed.")], profile)
    assert checked == {"book": {"value": "1", "evidence": "1", "span": {"page": 7, "start": 14, "end": 15}}}
    assert not dropped


def test_bronze_star_medal_requires_specific_words_in_the_quote():
    profile = load_profiles()["military"]
    raw = {"decorations_awards": [
        {"name": {"value": "Bronze Star Medal", "evidence": "3 Br. Stars"}},
        {"name": {"value": "Bronze Star Medal", "evidence": "bronze stars"}},
        {"name": {"value": "Bronze Star Medal", "evidence": "Bronze Star Medal"}},
    ]}
    checked, dropped = verify(raw, [Page(1, "3 Br. Stars and two bronze stars. Awarded the Bronze\nStar Medal.")], profile)
    assert checked["decorations_awards"][:2] == [{"name": None}, {"name": None}]
    assert checked["decorations_awards"][2]["name"]["evidence"] == "Bronze\nStar Medal"
    assert dropped == [{"path": f"decorations_awards[{i}].name", "reason": "value_rule_mismatch"} for i in (0, 1)]


def test_structural_schema_validation_after_dropping_a_field(tmp_path):
    path = tmp_path / "strict.yaml"
    path.write_text('''name: strict
version: 1
description: A profile requiring one verified name.
classify_hints: []
schema:
  type: object
  required: [name]
  properties:
    name:
      type: object
      required: [value, evidence, span]
      additionalProperties: false
      properties:
        value: {type: string}
        evidence: {type: string}
        span: {type: object}
prompt: Extract a name.
examples:
  - text: Ada Venn
    output: {name: {value: Ada Venn, evidence: Ada Venn}}
''', encoding="utf-8")
    profile = load_profiles((tmp_path,))["strict"]
    with pytest.raises(DistillError, match="verified record does not match"):
        verify({"name": {"value": "Ada Venn", "evidence": "Ada Venn"}}, [Page(1, "No name.")], profile)


@pytest.mark.parametrize("url", ["https://example.test", "http://localhost.example.test", "http://127.0.0.1@example.test",
                                 "http://[::ffff:127.0.0.1]:8790", "http://127.0.0.1:8790/path"])
def test_non_loopback_or_non_base_dispatcher_urls_are_rejected(url):
    with pytest.raises(DistillError, match="loopback"):
        loopback_endpoint(url)


def test_loopback_endpoints_are_canonicalized_without_a_hostname_lookup():
    assert loopback_endpoint("http://localhost:8790") == "http://127.0.0.1:8790/v1/submit"
    assert loopback_endpoint("http://[::1]:8790/") == "http://[::1]:8790/v1/submit"
