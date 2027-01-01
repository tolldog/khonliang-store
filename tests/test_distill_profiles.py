import pytest

from store.distill.client import DistillError, loopback_endpoint
from store.distill.evidence import Page, digest, verify
from store.distill.registry import load_profiles


def test_builtin_examples_are_grounded_in_their_synthetic_sources():
    profiles = load_profiles()
    assert set(profiles) == {"deed", "will", "probate_estate", "court_case", "obituary_funeral", "military",
                             "census", "county_history_bio", "directory_atlas", "map_plat", "generic"}
    for profile in profiles.values():
        for example in profile.examples:
            _, dropped = verify(example["output"], [Page(1, example["text"])], profile)
            assert dropped == [], profile.name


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
    assert dropped == ["people[1]", "places[0]"]
    assert "Straße" in digest(checked) and "Made Up" not in digest(checked) and "Imaginary" not in digest(checked)
    checked, dropped = verify({"people": [{"value": "X", "evidence": "s"}]}, [Page(1, "ß")], profile)
    assert checked["people"] == [None] and dropped == ["people[0]"]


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
