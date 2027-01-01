import httpx
import pytest

from store.distill import client


def submit(config, *texts):
    messages = [{"role": "user", "content": text} for text in texts]
    return client.submit(config, model="qwen2.5:7b", queue="default", messages=messages, schema={"type": "object"})


def fake_replies(monkeypatch, *results):
    outcomes = iter(results)
    calls = []

    def post(url, body, _timeout):
        calls.append(body)
        return httpx.Response(200, request=httpx.Request("POST", url), json={"result": next(outcomes)})

    monkeypatch.setattr(client, "_post", post)
    return calls


def test_configured_context_and_output_budgets_reach_dispatcher(tmp_path, monkeypatch):
    config = client.DistillConfig.from_section({"num_ctx": 12288, "num_predict": 1024}, tmp_path)
    calls = fake_replies(monkeypatch, {"stop_reason": "stop", "text": '{"name":"Ada Fen"}'})
    assert submit(config, "Ada Fen") == {"name": "Ada Fen"}
    assert [call["options"] for call in calls] == [{"temperature": 0, "num_ctx": 12288, "num_predict": 1024}]


@pytest.mark.parametrize("section", [{"num_ctx": True}, {"num_predict": 0}, {"num_ctx": 512, "num_predict": 512}])
def test_invalid_context_budgets_are_rejected(tmp_path, section):
    with pytest.raises(ValueError, match=r"distill\.num_"):
        client.DistillConfig.from_section(section, tmp_path)


def test_prompt_budget_counts_all_messages_before_dispatch(monkeypatch):
    config = client.DistillConfig(num_ctx=20, num_predict=10)
    calls = fake_replies(monkeypatch)
    with pytest.raises(client.DistillError, match="source too long for one call; pass pages") as exc:
        submit(config, "A" * 12, "B" * 12, "C" * 12)
    assert exc.value.code == "invalid"
    assert calls == []


@pytest.mark.parametrize(("initial", "retry"), [(1024, 2048), (5120, 8192)])
def test_length_stop_retries_with_increased_output_budget(monkeypatch, initial, retry):
    calls = fake_replies(monkeypatch, {"stop_reason": "length", "text": '{"name":'},
                         {"stop_reason": "stop", "text": '{"name":"Ada Fen"}'})
    assert submit(client.DistillConfig(num_predict=initial), "Ada Fen") == {"name": "Ada Fen"}
    assert [call["options"] for call in calls] == [
        {"temperature": 0, "num_ctx": 16384, "num_predict": limit} for limit in (initial, retry)
    ]
    assert calls[0]["messages"] == calls[1]["messages"]


def test_second_length_stop_does_not_retry_again(monkeypatch):
    truncated = {"stop_reason": "length", "text": '{"name":'}
    calls = fake_replies(monkeypatch, truncated, truncated)
    with pytest.raises(client.DistillError, match="output limit") as exc:
        submit(client.DistillConfig(num_predict=1024), "Ada Fen")
    assert exc.value.code == "invalid"
    assert [call["options"]["num_predict"] for call in calls] == [1024, 2048]


def test_retry_checks_prompt_against_larger_output_reservation(monkeypatch):
    calls = fake_replies(monkeypatch, {"stop_reason": "length", "text": '{"name":'})
    config = client.DistillConfig(num_ctx=30, num_predict=10)
    with pytest.raises(client.DistillError, match="source too long for one call; pass pages"):
        submit(config, "X" * 36)
    assert [call["options"]["num_predict"] for call in calls] == [10]
