"""Loopback-only dispatcher transport for source text."""

from dataclasses import dataclass
from ipaddress import ip_address
import json
import math
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx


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


def submit(config: DistillConfig, *, model: str, queue: str, messages: list, schema: dict) -> dict:
    endpoint = loopback_endpoint(config.dispatcher_url)
    payload = {
        "model": model, "messages": messages, "format": schema, "queue": queue,
        "caller": "store-typed", "timeout_s": config.timeout_s, "mode": "sync",
        "options": {"temperature": 0},
        "requirements": {"locality_acceptable": ["gpu_local", "cpu_local"]},
    }
    try:
        response = _post(endpoint, payload, config.timeout_s + 5)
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
        if result.get("stop_reason") in {"length", "cancelled", "error"}:
            raise ValueError
        return json.loads(result["text"], parse_constant=_nonfinite, parse_float=_finite_float)
    except (AttributeError, KeyError, TypeError, ValueError):
        raise DistillError("invalid", "dispatcher did not return complete distill JSON") from None
