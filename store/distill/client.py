"""Loopback-only dispatcher transport for source text."""

from dataclasses import dataclass
from ipaddress import ip_address
import json
import math
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx


_MAX_RETRY_PREDICT = 8192


class DistillError(ValueError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class DistillConfig:
    dispatcher_url: str = "http://127.0.0.1:8790"
    model: str = "qwen2.5:7b"
    classifier_model: str | None = None
    timeout_s: float = 120
    profile_dirs: tuple[Path, ...] = ()
    num_ctx: int = 16384
    num_predict: int = 4096

    @classmethod
    def from_section(cls, section, base: Path):
        if section is None:
            return cls()
        if not isinstance(section, dict):
            raise ValueError("distill must be a mapping")
        defaults = cls()
        values = {}
        for key in ("dispatcher_url", "model", "classifier_model"):
            value = section.get(key, getattr(defaults, key))
            if key == "classifier_model" and value is None:
                continue
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"distill.{key} must be a nonempty string")
            values[key] = value
        timeout = section.get("timeout_s", defaults.timeout_s)
        if type(timeout) not in (int, float) or not 0 < timeout < math.inf:
            raise ValueError("distill.timeout_s must be a positive finite number")
        dirs = section.get("profile_dirs", [])
        if not isinstance(dirs, list) or any(not isinstance(p, str) or not p.strip() for p in dirs):
            raise ValueError("distill.profile_dirs must be an array of paths")
        for key in ("num_ctx", "num_predict"):
            value = section.get(key, getattr(defaults, key))
            if type(value) is not int or value <= 0:
                raise ValueError(f"distill.{key} must be a positive integer")
            values[key] = value
        if values["num_predict"] >= values["num_ctx"]:
            raise ValueError("distill.num_predict must be smaller than distill.num_ctx")
        return cls(**values, timeout_s=timeout, profile_dirs=tuple(base / Path(p).expanduser() for p in dirs))


def loopback_endpoint(base_url: str) -> str:
    try:
        url = urlsplit(base_url)
        host = url.hostname
        port = url.port
        if (url.scheme not in ("http", "https") or not host or url.username is not None
                or url.password is not None or url.path not in ("", "/") or url.query or url.fragment):
            raise ValueError
        # Do not resolve localhost through DNS or permit alternate host spellings.
        address = ip_address("127.0.0.1" if host == "localhost" else host)
        if (not address.is_loopback
                or address.version == 6 and (address.ipv4_mapped is not None or address.scope_id is not None)):
            raise ValueError
        authority = str(address) if address.version == 4 else f"[{address}]"
        if port is not None:
            authority += f":{port}"
        return urlunsplit((url.scheme, authority, "/v1/submit", "", ""))
    except ValueError:
        raise DistillError("invalid", "typed distill requires a loopback dispatcher URL") from None


def _post(url, payload, timeout):
    with httpx.Client(trust_env=False, follow_redirects=False, timeout=timeout) as session:
        return session.post(url, json=payload)


def _nonfinite(_value):
    raise ValueError("nonfinite JSON number")


def _finite_float(value):
    result = float(value)
    if not math.isfinite(result):
        _nonfinite(value)
    return result


def source_message(content: str, purpose: str) -> dict[str, str]:
    if purpose:
        # Encode the scope as a single data value even if it contains newlines.
        content = f"Extract only: {json.dumps(purpose, ensure_ascii=False)}\n{content}"
    return {"role": "user", "content": content}


def _dispatcher_result(endpoint, payload, timeout) -> dict:
    try:
        response = _post(endpoint, payload, timeout)
        response.raise_for_status()
    except httpx.TimeoutException:
        raise DistillError("unavailable", "typed distill dispatcher timed out") from None
    except httpx.HTTPStatusError as exc:
        # An upstream response can quote the prompt; don't surface its body.
        status = exc.response.status_code
        code = "unavailable" if status in (408, 425, 429) or status >= 500 else "invalid"
        raise DistillError(code, f"typed distill dispatcher returned HTTP {status}") from None
    except httpx.RequestError:
        raise DistillError("unavailable", "cannot reach typed distill dispatcher") from None
    try:
        result = response.json()["result"]
        if not isinstance(result, dict):
            raise ValueError
        return result
    except (KeyError, TypeError, ValueError):
        raise DistillError("invalid", "dispatcher did not return complete distill JSON") from None


def submit(config: DistillConfig, *, model: str, queue: str, messages: list, schema: dict) -> dict:
    endpoint = loopback_endpoint(config.dispatcher_url)
    # Count instructions, examples and source text. Ollama's format schema
    # constrains decoding separately; it is not part of the prompt messages.
    prompt_chars = sum(len(message["content"]) for message in messages)

    def request(num_predict):
        # Approximately 3.5 chars per token; reserve space for the full output.
        if prompt_chars * 2 > (config.num_ctx - num_predict) * 7:
            raise DistillError("invalid", "source too long for one call; pass pages")
        return _dispatcher_result(endpoint, {
            "model": model, "messages": messages, "format": schema, "queue": queue,
            "caller": "store-typed", "timeout_s": config.timeout_s, "mode": "sync",
            "options": {"temperature": 0, "num_ctx": config.num_ctx, "num_predict": num_predict},
            "requirements": {"locality_acceptable": ["gpu_local", "cpu_local"]},
        }, config.timeout_s + 5)

    result = request(config.num_predict)
    if result.get("stop_reason") == "length":
        retry_predict = min(2 * config.num_predict, _MAX_RETRY_PREDICT)
        if retry_predict > config.num_predict:
            result = request(retry_predict)
        if result.get("stop_reason") == "length":
            raise DistillError("invalid", "dispatcher reached the distill output limit; pass fewer pages")

    try:
        if result.get("stop_reason") in {"cancelled", "error"}:
            raise ValueError
        return json.loads(result["text"], parse_constant=_nonfinite, parse_float=_finite_float)
    except (KeyError, TypeError, ValueError):
        raise DistillError("invalid", "dispatcher did not return complete distill JSON") from None
