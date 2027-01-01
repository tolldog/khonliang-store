"""Review routes for a dedicated loopback ViewerServer."""

from __future__ import annotations

import hmac
import json
import secrets
import sqlite3
from http.cookies import CookieError, SimpleCookie
from urllib.parse import parse_qs, unquote

from store.docs import DocumentError
from store.review.items import Invalid, Stale
from store.viewer import review_templates as tpl

_COOKIE = "store_review_session"
_FORM_LIMIT = 16 * 1024 * 1024  # URL encoding can triple the bytes of an edit.


def _filters(args):
    return {key: args.get(key, [default])[0] for key, default in (
        ("owner_agent", ""), ("kind", ""), ("band", ""), ("status", "open"),
    )}


def _integer(raw, label):
    try:
        value = int(raw)
    except ValueError as exc:
        raise Invalid(f"Invalid {label}") from exc
    if not 0 <= value < 2**63:
        raise Invalid(f"Invalid {label}")
    return value


class ReviewSite:
    def __init__(self, ledger, reviewer, *, wake, get_artifact):
        self.ledger = ledger
        self.reviewer = reviewer
        self.wake = wake
        self.get_artifact = get_artifact
        self._key = secrets.token_bytes(32)

    def _tokens(self, handler):
        jar = SimpleCookie()
        try:
            jar.load(handler.headers.get("Cookie", ""))
        except CookieError:
            return
        for name, morsel in jar.items():
            if not name.startswith(_COOKIE + "_"):
                continue
            cookie = morsel.value
            if len(cookie) == 64 and all(c in "0123456789abcdef" for c in cookie):
                yield self._token(cookie)

    def _token(self, cookie):
        return hmac.digest(self._key, cookie.encode(), "sha256").hex()

    def _csrf(self, handler):
        # Reuse a session across tabs. Distinct cookie names preserve both
        # sessions if two initial GETs race before the browser has any cookie.
        token = next(self._tokens(handler), None)
        if token is not None:
            return token, {}
        cookie = secrets.token_hex(32)
        return self._token(cookie), {
            "Set-Cookie": f"{_COOKIE}_{secrets.token_hex(8)}={cookie}; Path=/review; HttpOnly; SameSite=Strict",
        }

    def _page(self, handler, status, title, content, *, headers=None, keys=False):
        nonce = secrets.token_urlsafe(16)
        body = tpl.page(title, content, self.reviewer, nonce, keys=keys)
        csp = ("default-src 'none'; img-src 'self' data:; form-action 'self'; "
               f"script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; base-uri 'none'; frame-ancestors 'none'")
        handler._send(status, "text/html; charset=utf-8", body.encode(), csp=csp,
                      headers={"Referrer-Policy": "same-origin", **(headers or {})})

    def _notice(self, handler, status, text, *, item_id=None):
        link = tpl.link(tpl.item_url(item_id), "Open current item") if item_id else tpl.link("/review", "Back to queue")
        self._page(handler, status, "Review notice", f'<h1>Review notice</h1><p class="alert">{tpl.escape(text)}</p><p>{link}</p>')

    def _queue(self, filters, **params):
        return self.ledger.queue(owner_agent=filters["owner_agent"], kind=filters["kind"], band_name=filters["band"],
                                 status="" if filters["status"] == "all" else filters["status"], **params)

    def get(self, handler, parts, query):
        try:
            args = parse_qs(query, keep_blank_values=True, max_num_fields=20)
            offset = _integer(args.get("offset", ["0"])[0], "offset")
            filters = _filters(args)
            csrf, cookie_headers = self._csrf(handler)
            if parts == ["review"]:
                page = tpl.queue(self._queue(filters, offset=offset), filters, offset)
                self._page(handler, 200, "Queue", page, headers=cookie_headers)
            elif parts == ["review", "history"]:
                history_filters = {key: args.get(key, [""])[0] for key in ("item_id", "reviewer")}
                history = self.ledger.history(**history_filters, offset=offset)
                self._page(handler, 200, "History", tpl.history(history, history_filters, offset, csrf), headers=cookie_headers)
            elif parts == ["review", "calibration"]:
                self._page(handler, 200, "Calibration", tpl.calibration(self.ledger.calibration()), headers=cookie_headers)
            elif len(parts) == 3 and parts[1] == "item":
                item_id = unquote(parts[2])
                item = self.ledger.get(item_id)
                if item is None:
                    self._notice(handler, 404, "This review item is no longer available.")
                    return
                following = self._queue(filters, after=item_id)["items"]
                verdicts = self.ledger.history(item_id=item_id)["verdicts"]
                page = tpl.detail(item, filters, next((i for i in following if i["item_id"] != item_id), None), csrf,
                                  secrets.token_hex(24), self.get_artifact, verdicts)
                self._page(handler, 200, item["title"], page, headers=cookie_headers, keys=True)
            else:
                self._notice(handler, 404, "Unknown review page.")
        except (Invalid, ValueError) as exc:
            self._notice(handler, 400, str(exc))
        except (sqlite3.Error, DocumentError, OSError):
            self._notice(handler, 503, "The local review store is unavailable.")

    def post(self, handler, parts, query):
        decision = len(parts) == 3 and parts[1] == "item"
        retry = len(parts) == 4 and parts[1] == "verdict" and parts[3] == "retry"
        if not (decision or retry):
            self._notice(handler, 404, "Unknown review action.")
            return
        origin = handler.headers.get("Origin")
        if origin is not None and origin != f"http://{handler.headers['Host']}":
            self._notice(handler, 403, "Cross-origin review requests are forbidden.")
            return
        tokens = tuple(self._tokens(handler))
        if not tokens:
            self._notice(handler, 403, "Review session missing; reopen the page before submitting.")
            return
        try:
            length = _integer(handler.headers.get("Content-Length", "0"), "content length")
            if not 0 < length <= _FORM_LIMIT or handler.headers.get_content_type() != "application/x-www-form-urlencoded":
                raise Invalid("Expected a URL-encoded review form within the size limit")
            handler.connection.settimeout(10)
            form = parse_qs(handler.rfile.read(length).decode(), keep_blank_values=True,
                            max_num_fields=1024, errors="strict")

            def value(name):
                return form.get(name, [""])[0]

            submitted = value("csrf").encode()
            if not any(hmac.compare_digest(token.encode(), submitted) for token in tokens):
                self._notice(handler, 403, "Invalid review session token; reload the page and try again.")
                return
            if retry:
                item_id = self.ledger.retry(unquote(parts[2]))
                location = tpl.item_url(item_id)
            else:
                filters = _filters(parse_qs(query, keep_blank_values=True, max_num_fields=20))
                item_id = unquote(parts[2])
                action = value("action")
                # Parse only edits; a reviewer can reject an item with incomplete fields.
                edited = {}
                if action == "edit":
                    for key in form:
                        if key.startswith("text:"):
                            edited[key[5:]] = value(key).replace("\r\n", "\n")
                        elif key.startswith("optional-text:") and value(key):
                            edited[key[14:]] = value(key).replace("\r\n", "\n")
                        elif key.startswith("json:") and value(key).strip():
                            try:
                                edited[key[5:]] = json.loads(value(key))
                            except (ValueError, RecursionError) as exc:
                                raise Invalid(f"Invalid JSON in {key[5:]}") from exc
                self.ledger.decide(item_id, verdict_id=value("verdict_id"), expected_status=value("expected_status"),
                                   expected_version=_integer(value("expected_version"), "item version"), action=action,
                                   edited_fields=edited, note=value("note"), reviewer=self.reviewer)
                location = tpl.item_url(item_id, **filters)
            self.wake()
            handler._send(303, "text/plain; charset=utf-8", b"", headers={"Location": location})
        except Stale as exc:
            state = exc.current
            self._notice(handler, 409, f"{exc} Current status: {state['status']} (version {state['version']}).",
                         item_id=state["item_id"])
        except (ValueError, TimeoutError) as exc:
            self._notice(handler, 400, str(exc))
        except (sqlite3.Error, DocumentError, OSError):
            self._notice(handler, 503, "The local review store is unavailable.")
