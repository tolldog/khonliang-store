"""HTTP server backing the display(artifacts) skill.

Threaded :mod:`http.server` based — keeps the HTTP stack stdlib-only
and avoids dragging an async framework into the read-only render tier.

Lifecycle (per the FR):

* Lazy start on first use. The agent process reuses its viewer; a
  separate loopback listener is needed for blob URLs only when the
  viewer was explicitly bound to a non-loopback interface.
* No idle-shutdown / no TTL. The viewer survives until the agent
  process exits.
* Listen on IPv4 loopback by default. Other bind addresses require
  an explicit host.

Tabs carry their pre-fetched payload (``content_type / body /
metadata``). Blob routes use a synchronous provider for local,
materialized files; handlers don't call into the agent's event loop.
"""

from __future__ import annotations

import logging
import os
import secrets
import socket
import threading
from collections.abc import Callable
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from pathlib import Path
from shutil import copyfileobj
from typing import TYPE_CHECKING, Optional
from urllib.parse import parse_qs, quote, unquote, urlparse

from PIL import Image

from store.docs import DocumentUnavailable, PackIntegrityError, TierUnavailable
from store.docs.media import render_page
from store.viewer.renderers import render
from store.viewer.state import SessionRegistry, Tab
from store.viewer.templates import render_session_page

if TYPE_CHECKING:
    from store.viewer.review_site import ReviewSite

logger = logging.getLogger(__name__)

_ACCESS_TOKEN = secrets.token_urlsafe(32)
_ACCESS_TOKEN_BYTES = _ACCESS_TOKEN.encode()
_ACCESS_COOKIE = "store_viewer_access"


# Default Content-Security-Policy for non-page responses (healthz,
# 404s, DELETE replies). No `'unsafe-inline'` — these responses
# carry no inline scripts or styles. The session page builds a
# per-response variant with a nonce (see :func:`_csp_with_nonce`)
# so the CSP backstops any sanitizer bypass that injects an
# inline `<script>` without our matching nonce.
_CSP_HEADER = (
    "default-src 'self'; "
    "script-src 'self' https://cdn.jsdelivr.net; "
    "style-src 'self' https://cdn.jsdelivr.net; "
    "img-src 'self' data: blob: https:; "
    "font-src 'self' data: https://cdn.jsdelivr.net; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'none'"
)


def _csp_with_nonce(nonce: str) -> str:
    """Per-response CSP for the session page.

    Adds ``'nonce-<value>'`` to script-src + style-src so the
    templated inline ``<script>`` / ``<style>`` carrying the
    matching nonce can execute. Any inline tag *without* the
    matching nonce — including one a sanitizer bypass might
    inject — is refused by the browser.
    """
    return (
        "default-src 'self'; "
        f"script-src 'self' 'nonce-{nonce}' https://cdn.jsdelivr.net; "
        f"style-src 'self' 'nonce-{nonce}' https://cdn.jsdelivr.net; "
        "img-src 'self' data: blob: https:; "
        "font-src 'self' data: https://cdn.jsdelivr.net; "
        "connect-src 'self'; "
        "object-src 'none'; "
        "base-uri 'none'; "
        "frame-ancestors 'none'"
    )


class ViewerServer:
    """Thread-owned HTTP server holding viewer state.

    Use :func:`ensure_server` for the shared artifact viewer rather
    than constructing a server directly.
    """

    def __init__(
        self,
        *,
        host: str,
        port: int,
        registry: SessionRegistry,
        public_host: Optional[str] = None,
        review: ReviewSite | None = None,
    ) -> None:
        if review is not None and (host != "127.0.0.1" or public_host not in (None, host)):
            raise ValueError("Review requires a dedicated 127.0.0.1 listener")
        self.registry = registry
        self.review = review
        handler_cls = _make_handler(self)
        self._server = ThreadingHTTPServer((host, port), handler_cls)
        # ThreadingHTTPServer spawns a new thread per request and
        # those handler threads are non-daemon by default; a client
        # that leaves a connection open could prevent the agent
        # process from exiting cleanly. Mark them daemon so the
        # process can shut down even when a browser tab is still
        # holding a keep-alive socket.
        self._server.daemon_threads = True
        # Bind address (what the socket actually listens on) is
        # separate from the externally-visible host (what we put in
        # the returned URL). Binding on the FQDN can fail with
        # EADDRNOTAVAIL on hosts where the DNS name doesn't resolve
        # to a locally-configured interface; public_host allows a
        # reachable URL when an operator explicitly binds a wildcard.
        self.host = host
        self.public_host = public_host or host
        # Read the bound port back in case 0 was passed.
        self.port = self._server.server_address[1]
        self._thread: Optional[threading.Thread] = None

    @property
    def base_url(self) -> str:
        return f"http://{self.public_host}:{self.port}"

    def access_url(self, path: str) -> str:
        """Return a browser entry URL for a trusted display or review caller."""
        return f"{self.base_url}{path}?access={_ACCESS_TOKEN}"

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="store-viewer-http",
            daemon=True,
        )
        self._thread.start()
        logger.info("viewer started at %s", self.base_url)

    def shutdown(self) -> None:
        try:
            self._server.shutdown()
        except Exception:  # noqa: BLE001
            pass
        try:
            self._server.server_close()
        except Exception:  # noqa: BLE001
            pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None


# Module-level singleton management
# ---------------------------------------------------------------------------


_LOCK = threading.Lock()
_SERVER: Optional[ViewerServer] = None
_BLOB_SERVER: ViewerServer | None = None
_BlobProvider = Callable[[str], tuple[Path, str, str] | None]
_BLOB_PROVIDER: tuple[_BlobProvider, _BlobProvider] | None = None
_ARTIFACTS_ARE_PUBLIC: Callable[[tuple[Tab, ...]], bool] | None = None


def set_artifact_visibility(check: Callable[[tuple[Tab, ...]], bool]) -> None:
    """Check current Store policy before serving prefetched tabs to a remote peer."""
    global _ARTIFACTS_ARE_PUBLIC
    _ARTIFACTS_ARE_PUBLIC = check


def set_blob_provider(fn: _BlobProvider, *, for_remote: _BlobProvider | None = None) -> None:
    """Register (path, MIME type, sensitivity) providers for blob HTTP requests.

    An optional remote provider can reject private blobs with PermissionError
    before creating a cache file. The server still checks returned sensitivity.
    """
    global _BLOB_PROVIDER
    _BLOB_PROVIDER = (fn, for_remote if for_remote is not None else fn)


def blob_url(blob_id: str) -> str:
    """Return a loopback blob URL, starting the viewer if necessary."""
    global _BLOB_SERVER
    server = ensure_server()
    bound_ip = ip_address(server._server.server_address[0])
    if bound_ip.is_unspecified:
        base = f"http://127.0.0.1:{server.port}"
    elif bound_ip.is_loopback:
        base = f"http://{bound_ip}:{server.port}"
    else:
        # An explicitly selected interface need not accept loopback
        # traffic. Keep display's bind address unchanged.
        with _LOCK:
            if _BLOB_SERVER is None:
                _BLOB_SERVER = ViewerServer(host="127.0.0.1", port=0, registry=SessionRegistry())
                _BLOB_SERVER.start()
            base = _BLOB_SERVER.base_url
    return f"{base}/blob/{quote(blob_id, safe='')}"


def ensure_server(
    *,
    host: Optional[str] = None,
    port: int = 0,
    registry: Optional[SessionRegistry] = None,
) -> ViewerServer:
    """Return the running viewer, starting it on first call.

    Subsequent calls return the cached instance — the registry
    passed on the first call wins, on the assumption that a single
    agent process owns the viewer for its lifetime.

    ``host`` is the bind address. An omitted or blank host binds
    ``127.0.0.1`` and uses it in the URL. An explicit host is also
    advertised in the URL, except for ``0.0.0.0`` (all interfaces),
    which advertises a hostname or IP instead.
    """
    global _SERVER
    with _LOCK:
        if _SERVER is not None:
            return _SERVER
        bind_host = (host or "").strip() or "127.0.0.1"
        public_host = _resolve_external_host() if bind_host == "0.0.0.0" else bind_host
        srv = ViewerServer(
            host=bind_host,
            port=port,
            registry=registry or SessionRegistry(),
            public_host=public_host,
        )
        srv.start()
        _SERVER = srv
        return srv


def _reset_for_tests() -> None:
    """Test-only hook: stop the cached singleton and drop the provider."""
    global _SERVER, _BLOB_SERVER, _BLOB_PROVIDER
    with _LOCK:
        if _SERVER is not None:
            _SERVER.shutdown()
            _SERVER = None
        if _BLOB_SERVER is not None:
            _BLOB_SERVER.shutdown()
            _BLOB_SERVER = None
        _BLOB_PROVIDER = None


def _is_unusable_external_host(name: str) -> bool:
    """True if the URL we'd build with ``name`` won't be reachable.

    Lumps three "won't work" cases together so the caller can
    treat them uniformly and move to the next candidate / fallback:

    * empty / loopback alias (``localhost`` / ``localhost.*`` /
      ``localhost.localdomain``)
    * resolves only to 127.0.0.0/8 — a name that happens to map to
      loopback still yields an unreachable URL
    * doesn't resolve at all — embedding it in a URL is just as
      broken as a loopback-only name
    """
    n = (name or "").strip().lower()
    if not n:
        return True
    if n in ("localhost", "localhost.localdomain"):
        return True
    if n.startswith("localhost."):
        return True
    try:
        infos = socket.getaddrinfo(n, None, family=socket.AF_INET)
    except OSError:
        # Unresolvable name — embedding it in a URL produces a
        # broken URL, so treat it as unusable just like a loopback.
        return True
    if not infos:
        return True
    return all(sockaddr[0].startswith("127.") for *_, sockaddr in infos)


def _resolve_external_host() -> str:
    """Pick a hostname the URL we hand back can actually be hit on.

    Prefers the FQDN; falls back to ``gethostname()``. Per the FR,
    the user runs the bus on a headless box and views from a
    laptop, so a loopback-only or unresolvable hostname defeats
    the purpose. If both names are unusable, probe for a non-
    loopback egress IPv4 (UDP-connect to a public address has the
    kernel pick the outbound interface so we can read its bound
    address back without sending traffic). Final fallback is
    ``127.0.0.1`` plus a warning — useful when the agent and the
    browser are on the same host, and the warning surfaces the
    "remote-laptop view won't work" failure mode.
    """
    for resolver in (socket.getfqdn, socket.gethostname):
        try:
            name = resolver()
        except OSError:
            continue
        if name and not _is_unusable_external_host(name):
            return name
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("8.8.8.8", 80))
            ip = probe.getsockname()[0]
    except OSError:
        ip = ""
    if ip and not ip.startswith("127."):
        return ip
    logger.warning(
        "viewer host resolution: no non-loopback name or egress IPv4 found; "
        "falling back to 127.0.0.1 — the URL won't be reachable from another machine"
    )
    return "127.0.0.1"


# Request handler factory
# ---------------------------------------------------------------------------


def _make_handler(server: ViewerServer) -> type[BaseHTTPRequestHandler]:
    """Build a handler class bound to ``server``.

    Done as a factory because :class:`BaseHTTPRequestHandler` is
    instantiated per-request by the framework — we need a stable
    place to hang the registry reference without using globals.
    """

    registry = server.registry

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: object) -> None:
            # http.server includes the raw request line, which may carry access.
            pass

        def _allow_access(self, parsed, *, bootstrap=False) -> bool:
            hosts = {server.host, server.public_host}
            if server.host == "0.0.0.0":
                hosts.add("127.0.0.1")
            if self.headers.get("Host") not in {f"{host}:{server.port}" for host in hosts}:
                self._send(403, "text/plain; charset=utf-8", b"forbidden")
                return False
            if bootstrap:
                try:
                    values = parse_qs(parsed.query, max_num_fields=20).get("access")
                except ValueError:
                    values = None
                if values and len(values) == 1 and secrets.compare_digest(values[0].encode(), _ACCESS_TOKEN_BYTES):
                    # Remove the credential before rendering content, following links, or fetching images.
                    self._send(303, "text/plain; charset=utf-8", b"", headers={
                        "Location": parsed.path,
                        "Set-Cookie": f"{_ACCESS_COOKIE}={_ACCESS_TOKEN}; Path=/; HttpOnly; SameSite=Strict",
                    })
                    return False
            cookies = SimpleCookie()
            try:
                cookies.load(self.headers.get("Cookie", ""))
            except CookieError:
                cookies.clear()
            cookie = cookies.get(_ACCESS_COOKIE)
            if cookie is not None and secrets.compare_digest(cookie.value.encode(), _ACCESS_TOKEN_BYTES):
                return True
            self._send(403, "text/plain; charset=utf-8", b"forbidden")
            return False

        def _allow_review_host(self) -> bool:
            if server.review is None:
                return True
            # Reject browser requests via DNS aliases, even when the alias
            # resolves to loopback (DNS rebinding). Trust socket peer, not XFF.
            if (self.headers.get("Host") == f"{server.host}:{server.port}"
                    and ip_address(self.client_address[0]).is_loopback):
                return True
            self._send(403, "text/plain; charset=utf-8", b"review requires loopback")
            return False

        def do_GET(self) -> None:  # noqa: N802 — http.server convention
            if not self._allow_review_host():
                return
            parsed = urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            if parts == ["healthz"]:
                self._send(200, "text/plain; charset=utf-8", b"ok")
                return
            review = server.review is not None and parts[:1] == ["review"]
            view = len(parts) == 2 and parts[0] == "view"
            bootstrap = ((review and parsed.path == "/review")
                         or (view and parsed.path == f"/view/{parts[1]}"))
            if not self._allow_access(parsed, bootstrap=bootstrap):
                return
            if review:
                server.review.get(self, parts, parsed.query)
                return
            if view:
                self._serve_session(parts[1])
                return
            if len(parts) == 2 and parts[0] == "blob":
                self._serve_blob(unquote(parts[1]))
                return
            if len(parts) == 3 and parts[0] == "blob" and parts[2] == "thumb":
                self._serve_blob(unquote(parts[1]), thumb_query=parsed.query)
                return
            self._send(404, "text/plain; charset=utf-8", b"not found")

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if not self._allow_review_host() or not self._allow_access(parsed):
                return
            parts = [p for p in parsed.path.split("/") if p]
            if server.review is not None and parts[:1] == ["review"]:
                server.review.post(self, parts, parsed.query)
                return
            self._send(404, "text/plain; charset=utf-8", b"not found")

        def do_DELETE(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if not self._allow_review_host() or not self._allow_access(parsed):
                return
            parts = [p for p in parsed.path.split("/") if p]
            # DELETE /view/<session>/tab/<tab_id>
            if (
                len(parts) == 4
                and parts[0] == "view"
                and parts[2] == "tab"
            ):
                ok = registry.drop_tab(parts[1], parts[3])
                self._send(
                    204 if ok else 404,
                    "text/plain; charset=utf-8",
                    b"" if ok else b"not found",
                )
                return
            # DELETE /view/<session>
            if len(parts) == 2 and parts[0] == "view":
                ok = registry.drop_session(parts[1])
                self._send(
                    204 if ok else 404,
                    "text/plain; charset=utf-8",
                    b"" if ok else b"not found",
                )
                return
            self._send(404, "text/plain; charset=utf-8", b"not found")

        # -- helpers ---------------------------------------------------------

        def _serve_blob(self, blob_id: str, *, thumb_query: str | None = None) -> None:
            providers = _BLOB_PROVIDER
            # Check the socket peer, not user-controlled forwarding headers.
            local = ip_address(self.client_address[0]).is_loopback
            try:
                blob = providers[0 if local else 1](blob_id) if providers is not None else None
            except PermissionError:
                self._send(403, "text/plain; charset=utf-8", b"forbidden")
                return
            except (DocumentUnavailable, PackIntegrityError, TierUnavailable):
                logger.warning("cannot materialize viewer blob", exc_info=True)
                self._send(503, "text/plain; charset=utf-8", b"blob storage unavailable")
                return
            if blob is None:
                self._send(404, "text/plain; charset=utf-8", b"unknown blob")
                return
            path, mime, sensitivity = blob
            if sensitivity != "public" and not local:
                self._send(403, "text/plain; charset=utf-8", b"forbidden")
                return
            if thumb_query is not None:
                try:
                    params = parse_qs(thumb_query, keep_blank_values=True)
                    page = int(params.get("page", ["1"])[0])
                    max_px = min(int(params.get("max_px", ["512"])[0]), 1024)
                    jpeg = render_page(path, page, max_px)
                except FileNotFoundError:
                    self._send(404, "text/plain; charset=utf-8", b"unknown blob")
                    return
                except (ValueError, OSError, RuntimeError, Image.DecompressionBombError):
                    self._send(400, "text/plain; charset=utf-8", b"invalid thumbnail request")
                    return
                self._send(200, "image/jpeg", jpeg)
                return
            try:
                stream = path.open("rb")
            except FileNotFoundError:
                self._send(404, "text/plain; charset=utf-8", b"unknown blob")
                return
            with stream:
                self._send_headers(200, mime, os.fstat(stream.fileno()).st_size)
                copyfileobj(stream, self.wfile)

        def _serve_session(self, session_id: str) -> None:
            # Snapshot under the registry lock so a concurrent
            # DELETE doesn't mutate the tab list mid-render.
            snap = registry.session_snapshot(session_id)
            if snap is None:
                self._send(404, "text/plain; charset=utf-8", b"unknown session")
                return
            session, tabs = snap
            if not ip_address(self.client_address[0]).is_loopback:
                public = (_ARTIFACTS_ARE_PUBLIC(tabs) if _ARTIFACTS_ARE_PUBLIC is not None else
                          all(tab.metadata.get("sensitivity") != "private" for tab in tabs))
                if not public:
                    self._send(403, "text/plain; charset=utf-8", b"private artifacts require loopback")
                    return
            rendered: dict[str, str] = {}
            for tab in tabs:
                rendered[tab.tab_id] = render(
                    tab.content_type, tab.body, tab.metadata
                )
            # Per-response CSP nonce — emitted on the inline
            # <script>/<style> tags inside the page; the response
            # CSP header allows only inline tags carrying this
            # exact nonce, so a sanitizer-bypass injection of a
            # bare <script> can't execute.
            nonce = secrets.token_urlsafe(16)
            html_body = render_session_page(
                session.session_id,
                layout=session.layout,
                tabs=tabs,
                rendered_panes=rendered,
                nonce=nonce,
            )
            self._send(
                200,
                "text/html; charset=utf-8",
                html_body.encode("utf-8"),
                csp=_csp_with_nonce(nonce),
            )

        def _send(
            self,
            status: int,
            content_type: str,
            body: bytes,
            *,
            csp: Optional[str] = None,
            headers: dict[str, str] | None = None,
        ) -> None:
            self._send_headers(status, content_type, len(body), csp=csp, headers=headers)
            if body:
                self.wfile.write(body)

        def _send_headers(
            self, status: int, content_type: str, size: int, *, csp: str | None = None,
            headers: dict[str, str] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Security-Policy", csp or _CSP_HEADER)
            self.send_header("X-Content-Type-Options", "nosniff")
            # Do not send viewer URLs to external sites in Referer headers.
            default_headers = {"Referrer-Policy": "no-referrer", "Cache-Control": "no-store"}
            # Sessions are documented as ephemeral; ensure the
            # browser doesn't keep a copy after the user closes
            # the tab.
            for name, value in (default_headers | (headers or {})).items():
                self.send_header(name, value)
            self.end_headers()

    return _Handler
