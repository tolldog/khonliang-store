from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
from PIL import Image

from store.viewer import server as viewer_server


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
    viewer_server.set_blob_provider(records.get)
    try:
        yield blob_id, public_id, path
    finally:
        viewer_server._reset_for_tests()


def test_blob_routes_allow_loopback_and_validate_thumbnail_options(blobs, monkeypatch):
    private, _, path = blobs
    url = viewer_server.blob_url(private)
    assert url.startswith("http://127.0.0.1:")
    http_server = viewer_server.ensure_server()._server
    get_request = http_server.get_request

    def loopback_peer():
        sock, (_, port) = get_request()
        return sock, ("::1", port)

    with urlopen(url, timeout=2) as response:
        assert response.status == 200
        assert response.headers.get_content_type() == "image/png"
        assert response.headers["Cache-Control"] == "no-store"
        assert response.read() == path.read_bytes()
    monkeypatch.setattr(http_server, "get_request", loopback_peer)
    with urlopen(f"{url}/thumb?page=1&max_px=9999", timeout=2) as response:
        assert response.status == 200
        assert response.headers.get_content_type() == "image/jpeg"
        with Image.open(BytesIO(response.read())) as thumb:
            assert thumb.size == (1024, 512)
    for query in ("page=2", "page=0", "page=", "max_px=-1"):
        with pytest.raises(HTTPError) as exc:
            urlopen(f"{url}/thumb?{query}", timeout=2)
        assert exc.value.code == 400


def test_blob_url_decodes_id_and_corrupt_pdf_thumbnail_returns_400(blobs, tmp_path):
    blob_id = "broken PDF/%"
    path = tmp_path / "broken.pdf"
    data = b"%PDF-1.7\nnot a PDF document"
    path.write_bytes(data)
    viewer_server.set_blob_provider({blob_id: (path, "application/pdf", "public")}.get)
    url = viewer_server.blob_url(blob_id)

    with urlopen(url, timeout=2) as response:
        assert response.headers.get_content_type() == "application/pdf"
        assert response.read() == data
    with pytest.raises(HTTPError) as exc:
        urlopen(f"{url}/thumb", timeout=2)
    assert exc.value.code == 400


def test_blob_url_keeps_loopback_with_a_display_bound_to_lan(blobs, monkeypatch):
    private, _, path = blobs
    lan_viewer = SimpleNamespace(_server=SimpleNamespace(server_address=("192.0.2.1", 1234)))
    monkeypatch.setattr(viewer_server, "ensure_server", lambda: lan_viewer)
    url = viewer_server.blob_url(private)
    assert url.startswith("http://127.0.0.1:")
    with urlopen(url, timeout=2) as response:
        assert response.status == 200
        assert response.read() == path.read_bytes()


def test_blob_routes_use_socket_peer_and_hide_private_bytes(blobs, monkeypatch):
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
                urlopen(request, timeout=2)
            assert exc.value.code == status
    with urlopen(public_url, timeout=2) as response:
        assert response.status == 200
        assert response.read() == path.read_bytes()
    with urlopen(f"{public_url}/thumb", timeout=2) as response:
        assert response.status == 200
        with Image.open(BytesIO(response.read())) as thumb:
            assert thumb.size == (512, 256)

    def local_alias():
        sock, (_, port) = get_request()
        return sock, ("127.12.34.56", port)

    monkeypatch.setattr(http_server, "get_request", local_alias)
    with urlopen(private_url, timeout=2) as response:
        assert response.status == 200
        assert response.read() == path.read_bytes()
