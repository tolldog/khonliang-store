from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, Request, build_opener, urlopen

import pytest
from PIL import Image

from store.viewer import PreparedTab, display, server as viewer_server
from store.viewer.state import ArtifactRef


@pytest.fixture
def blobs(tmp_path):
    viewer_server._reset_for_tests()
    path = tmp_path / "blob.png"
    Image.new("RGB", (1600, 800), "steelblue").save(path)
    blob_id = "blob_" + "a" * 24
    public_id = "blob_" + "b" * 24
    records = {
        blob_id: (path, "image/png", "private"),
        public_id: (path, "image/png", "public"),
    }

    def public_only(requested):
        record = records.get(requested)
        if record is not None and record[2] != "public":
            raise PermissionError
        return record

    viewer_server.set_blob_provider(records.get, public_only=public_only)
    try:
        yield blob_id, public_id, path
    finally:
        viewer_server._reset_for_tests()


@pytest.fixture
def browser(blobs):
    opener = build_opener(HTTPCookieProcessor())
    entry = display([PreparedTab(ArtifactRef("preview"), "text/plain", b"Preview")])
    with opener.open(entry["url"], timeout=2) as response:
        assert response.status == 200
    return opener


def test_public_blob_urls_work_without_viewer_access_cookie(blobs):
    _, public, path = blobs
    url = viewer_server.blob_url(public)
    with urlopen(url, timeout=2) as response:
        assert response.read() == path.read_bytes()
        assert "Set-Cookie" not in response.headers
    with urlopen(f"{url}/thumb", timeout=2) as response:
        assert response.headers.get_content_type() == "image/jpeg"
    with pytest.raises(HTTPError) as rejected:
        urlopen(Request(url, headers={"Host": "untrusted.invalid"}), timeout=2)
    assert rejected.value.code == 403


def test_blob_routes_allow_loopback_and_validate_thumbnail_options(blobs, browser, monkeypatch):
    private, _, path = blobs
    url = viewer_server.blob_url(private)
    assert url.startswith("http://127.0.0.1:")
    http_server = viewer_server.ensure_server()._server
    get_request = http_server.get_request

    def loopback_peer():
        sock, (_, port) = get_request()
        return sock, ("::1", port)

    for route in (url, url + "/thumb"):
        with pytest.raises(HTTPError) as rejected:
            urlopen(route, timeout=2)
        assert rejected.value.code == 403
    with browser.open(url, timeout=2) as response:
        assert response.status == 200
        assert response.headers.get_content_type() == "image/png"
        assert response.headers["Cache-Control"] == "no-store"
        assert response.read() == path.read_bytes()
    monkeypatch.setattr(http_server, "get_request", loopback_peer)
    with browser.open(f"{url}/thumb?page=1&max_px=9999", timeout=2) as response:
        assert response.status == 200
        assert response.headers.get_content_type() == "image/jpeg"
        with Image.open(BytesIO(response.read())) as thumb:
            assert thumb.size == (1024, 512)
    for query in ("page=2", "page=0", "page=", "max_px=-1"):
        with pytest.raises(HTTPError) as exc:
            browser.open(f"{url}/thumb?{query}", timeout=2)
        assert exc.value.code == 400


def test_blob_url_decodes_id_and_corrupt_pdf_thumbnail_returns_400(blobs, browser, tmp_path):
    blob_id = "broken PDF/%"
    path = tmp_path / "broken.pdf"
    data = b"%PDF-1.7\nnot a PDF document"
    path.write_bytes(data)
    provider = {blob_id: (path, "application/pdf", "public")}.get
    viewer_server.set_blob_provider(provider, public_only=provider)
    url = viewer_server.blob_url(blob_id)

    with browser.open(url, timeout=2) as response:
        assert response.headers.get_content_type() == "application/pdf"
        assert response.read() == data
    with pytest.raises(HTTPError) as exc:
        browser.open(f"{url}/thumb", timeout=2)
    assert exc.value.code == 400


def test_blob_url_keeps_loopback_with_a_display_bound_to_lan(blobs, browser, monkeypatch):
    private, _, path = blobs
    lan_viewer = SimpleNamespace(_server=SimpleNamespace(server_address=("192.0.2.1", 1234)))
    monkeypatch.setattr(viewer_server, "ensure_server", lambda: lan_viewer)
    url = viewer_server.blob_url(private)
    assert url.startswith("http://127.0.0.1:")
    with browser.open(url, timeout=2) as response:
        assert response.status == 200
        assert response.read() == path.read_bytes()


def test_blob_routes_use_socket_peer_and_hide_private_bytes(blobs, browser, monkeypatch):
    private, public, path = blobs
    private_url = viewer_server.blob_url(private)
    public_url = viewer_server.blob_url(public)
    unknown_url = viewer_server.blob_url("blob_" + "c" * 24)
    http_server = viewer_server.ensure_server()._server
    get_request = http_server.get_request

    def remote_peer():
        sock, (_, port) = get_request()
        return sock, ("192.0.2.10", port)

    monkeypatch.setattr(http_server, "get_request", remote_peer)
    for suffix in ("", "/thumb"):
        for url, status in [(private_url, 403), (unknown_url, 404)]:
            request = Request(url + suffix, headers={"X-Forwarded-For": "127.0.0.1"})
            with pytest.raises(HTTPError) as exc:
                browser.open(request, timeout=2)
            assert exc.value.code == status
    with browser.open(public_url, timeout=2) as response:
        assert response.status == 200
        assert response.read() == path.read_bytes()
    with browser.open(f"{public_url}/thumb", timeout=2) as response:
        assert response.status == 200
        with Image.open(BytesIO(response.read())) as thumb:
            assert thumb.size == (512, 256)

    def local_alias():
        sock, (_, port) = get_request()
        return sock, ("127.12.34.56", port)

    monkeypatch.setattr(http_server, "get_request", local_alias)
    with browser.open(private_url, timeout=2) as response:
        assert response.status == 200
        assert response.read() == path.read_bytes()
