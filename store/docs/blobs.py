"""Binary registrations, materialization, and immutable per-page OCR versions."""

from __future__ import annotations

import base64
import errno
import grp
import hashlib
import http.client
import io
import ipaddress
import json
import math
import mimetypes
import os
import re
import secrets
import socket
import stat
import tempfile
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from PIL import Image

from . import DocumentConflict, DocumentInvalid, DocumentNotFound, DocumentUnavailable
from . import media, storage
from .retrieve import budget_error, wire_size
from .search import deactivate_version, index_version, init_search

MIB = 1024 * 1024
RESPONSE_LIMIT = 2 * MIB
_KINDS = {"scan", "pdf", "map", "photo", "render"}
_SENSITIVITIES = {"public", "private"}
_ID = re.compile(r"blob_([0-9a-f]{24})")
_SOURCE_FIELDS = {"url", "repository", "citation", "accessed_at"}
_PAGE_FIELDS = ("confidence", "needs_review", "script_hint", "review_reason")


@dataclass(frozen=True, slots=True)
class BlobConfig:
    allowed_roots: tuple[Path, ...] = ()
    cache_dir: Path | None = None
    max_bytes: int = 512 * MIB
    url_fetch: bool = False
    url_max_bytes: int = 64 * MIB


def _json(value) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


def _bounded(result: dict) -> dict:
    if wire_size(result) > RESPONSE_LIMIT:
        raise budget_error()
    return result


def _str(value, name: str, limit: int = 4096) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit or "\x00" in value:
        raise DocumentInvalid(f"{name} must be a nonempty string of at most {limit} characters")
    return value


def _int(value, name: str, minimum: int, maximum: int = 2**63 - 1) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise DocumentInvalid(f"{name} must be an integer between {minimum} and {maximum}")
    return value


def _obj(value, name: str) -> dict:
    if value is None:
        return {}
    if not isinstance(value, dict) or len(_json(value).encode()) > 32_768:
        raise DocumentInvalid(f"{name} must be a JSON object of at most 32768 bytes")
    return value


def _blob_id(digest: str) -> str:
    return f"blob_{digest[:24]}"


def _lookup(conn, blob_id: str):
    match = _ID.fullmatch(_str(blob_id, "blob_id", 29))
    if not match:
        raise DocumentInvalid("invalid blob_id")
    row = conn.execute(
        """SELECT body_hash, size, media_json, sensitivity FROM blobs
           WHERE substr(body_hash, 1, 24) = ? AND media_json IS NOT NULL""", (match[1],),
    ).fetchone()
    if row is None:
        raise DocumentNotFound("blob not found")
    return row


@contextmanager
def _open_allowed(path: str, roots: tuple[Path, ...]):
    if not roots:
        raise DocumentInvalid("path puts require blobs.allowed_roots to be configured")
    path = Path(path).expanduser().resolve(strict=True)
    if not any(path.is_relative_to(root) and path != root for root in roots):
        raise DocumentInvalid("path is outside blobs.allowed_roots")
    # Walk the already-checked realpath without following replacement symlinks.
    # Nonblocking open keeps a substituted FIFO from hanging the Store.
    flags = os.O_RDONLY | os.O_NOFOLLOW
    with ExitStack() as stack:
        fd = os.open(path.anchor, flags | os.O_DIRECTORY)
        stack.callback(os.close, fd)
        for component in path.parts[1:-1]:
            fd = os.open(component, flags | os.O_DIRECTORY, dir_fd=fd)
            stack.callback(os.close, fd)
        fd = os.open(path.name, flags | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(fd, "rb") as source:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise DocumentInvalid("path must refer to a regular file")
            yield source, path


@contextmanager
def _open_url(url: str):
    # Resolve and pin each request (including redirects) to public-only addresses.
    # Do not honor environment proxies or pass credentials on to redirects.
    for _ in range(6):
        parts = urlsplit(url)
        if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None:
            raise DocumentInvalid("url must be an HTTP(S) URL without credentials")
        port = parts.port or (443 if parts.scheme == "https" else 80)
        addresses = list(dict.fromkeys(
            row[4][0] for row in socket.getaddrinfo(parts.hostname, port, type=socket.SOCK_STREAM)
        ))
        if not addresses or any(
            not (ip := ipaddress.ip_address(address)).is_global or ip.is_multicast
            for address in addresses
        ):
            raise DocumentInvalid("url must resolve only to public addresses")
        connect = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
        connection = connect(parts.hostname, port, timeout=15)

        def pinned_connect(_address, timeout, source_address):
            for address in addresses:
                try:
                    return socket.create_connection((address, port), timeout, source_address)
                except OSError as exc:
                    failure = exc
            raise failure

        connection._create_connection = pinned_connect
        try:
            target = parts.path or "/"
            if parts.query:
                target += "?" + parts.query
            connection.request("GET", target)
            with connection.getresponse() as response:
                if response.status in {301, 302, 303, 307, 308} and response.getheader("Location"):
                    url = urljoin(url, response.getheader("Location"))
                    continue
                if response.status != 200:
                    raise DocumentInvalid(f"url returned HTTP {response.status}")
                yield response
                return
        finally:
            connection.close()
    raise DocumentInvalid("too many url redirects")


def _stage(config: BlobConfig, destination: Path, path, url, content_b64) -> tuple[str, int, str | None]:
    if sum(value is not None for value in (path, url, content_b64)) != 1:
        raise DocumentInvalid("provide exactly one of path, url, content_b64")
    cap, locator = config.max_bytes, None
    with ExitStack() as stack:
        if path is not None:
            name = _str(path, "path")
            try:
                source, resolved = stack.enter_context(_open_allowed(name, config.allowed_roots))
            except (OSError, RuntimeError) as exc:
                raise DocumentInvalid("path cannot be opened under blobs.allowed_roots") from exc
            locator = str(resolved)
            if os.fstat(source.fileno()).st_size > cap:
                raise DocumentInvalid(f"input exceeds {cap} bytes")
        elif url is not None:
            locator = _str(url, "url")
            if not config.url_fetch:
                raise DocumentInvalid("URL fetch is disabled by blobs.url_fetch")
            cap = min(cap, config.url_max_bytes)
            source = stack.enter_context(_open_url(locator))
            length = source.getheader("Content-Length")
            if length is not None and int(length) > cap:
                raise DocumentInvalid(f"input exceeds {cap} bytes")
        else:
            cap = min(cap, MIB)
            if not isinstance(content_b64, str) or not content_b64:
                raise DocumentInvalid("content_b64 must be a nonempty base64 string")
            if len(content_b64) > ((cap + 2) // 3) * 4:
                raise DocumentInvalid(f"content_b64 decoded size exceeds {cap} bytes")
            try:
                data = base64.b64decode(content_b64, validate=True)
            except ValueError as exc:
                raise DocumentInvalid("content_b64 is not valid base64") from exc
            if len(data) > cap:
                raise DocumentInvalid(f"content_b64 decoded size exceeds {cap} bytes")
            source = io.BytesIO(data)

        digest, size = hashlib.sha256(), 0
        with destination.open("wb") as dest:
            while chunk := source.read(min(MIB, cap + 1 - size)):
                size += len(chunk)
                if size > cap:
                    raise DocumentInvalid(f"input exceeds {cap} bytes")
                dest.write(chunk)
                digest.update(chunk)
        if url is not None and length is not None and size != int(length):
            raise DocumentInvalid("url response length does not match Content-Length")
        return digest.hexdigest(), size, locator


def _registration(project, owner, title, kind, source, sensitivity, metadata, source_locator):
    _str(project, "project", 256)
    _str(owner, "owner", 256)
    _str(title, "title", 1024)
    if _str(kind, "kind") not in _KINDS:
        raise DocumentInvalid("kind must be scan, pdf, map, photo, or render")
    if _str(sensitivity, "sensitivity") not in _SENSITIVITIES:
        raise DocumentInvalid("sensitivity must be public or private")
    source = _obj(source, "source")
    if source.keys() - _SOURCE_FIELDS:
        raise DocumentInvalid("invalid source field")
    metadata = _obj(metadata, "metadata")
    if source_locator is not None:
        _str(source_locator, "source_locator")
    return (project, owner, title, kind, _json(source), sensitivity, _json(metadata), source_locator)


def _register(conn, digest, mime, fields, now, *, deduplicate_unlocated: bool = True) -> tuple[str, bool]:
    project, owner, title, kind, source, sensitivity, metadata, locator = fields
    if locator is not None:
        existing = conn.execute(
            """SELECT d.document_id, r.body_hash FROM documents d LEFT JOIN blob_registrations r USING(document_id)
               WHERE d.project = ? AND d.owner = ? AND d.source_locator = ?""", (project, owner, locator),
        ).fetchone()
    elif deduplicate_unlocated:
        existing = conn.execute(
            """SELECT d.document_id, r.body_hash FROM documents d JOIN blob_registrations r USING(document_id)
               WHERE d.project = ? AND d.owner = ? AND d.source_locator IS NULL AND r.body_hash = ?
               ORDER BY d.rowid LIMIT 1""", (project, owner, digest),
        ).fetchone()
    else:
        existing = None
    if existing is not None and existing[1] != digest:
        raise DocumentConflict("source locator is already registered to a different document body")
    # A private registration permanently tightens the shared bytes' policy until GC.
    conn.execute(
        """UPDATE blobs SET orphaned_at = NULL, sensitivity = CASE WHEN ? = 'private' THEN 'private'
           ELSE sensitivity END WHERE body_hash = ?""", (sensitivity, digest),
    )
    if existing is not None:
        return existing[0], False
    document_id, version_id = f"doc_{secrets.token_hex(12)}", f"ver_{secrets.token_hex(12)}"
    conn.execute(
        """INSERT INTO documents(document_id, project, owner, title, source_locator, media_type,
                                 head_version_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (document_id, project, owner, title, locator, mime, version_id, now, now),
    )
    conn.execute(
        """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256, extractor,
                                    extractor_version, source_locator, created_at)
           VALUES (?, ?, ?, ?, 'raw', '1', ?, ?)""",
        (version_id, document_id, hashlib.sha256(b"").hexdigest(), digest, locator, now),
    )
    conn.execute(
        """INSERT INTO blob_registrations(document_id, body_hash, kind, sensitivity, source_json, metadata_json)
           VALUES (?, ?, ?, ?, ?, ?)""", (document_id, digest, kind, sensitivity, source, metadata),
    )
    return document_id, True


def _near_duplicates(conn, digest, hashes) -> list[dict]:
    if not hashes:
        return []
    from heapq import nsmallest

    def matches():
        for other, page, dhash in conn.execute(
            """SELECT p.body_hash, p.page, p.dhash FROM blob_page_hashes p JOIN blobs b USING(body_hash)
               WHERE p.body_hash <> ? AND b.orphaned_at IS NULL""", (digest,),
        ):
            distance = min(media.hamming(candidate, dhash) for candidate in hashes)
            if distance <= 6:
                yield distance, other, page

    return [{"blob_id": _blob_id(other), "page": page, "distance": distance}
            for distance, other, page in nsmallest(100, matches())]


class BlobStore:
    def __init__(self, config: BlobConfig):
        self.config = config

    def put(self, connection, *, project, owner, title, kind, path=None, url=None, content_b64=None,
            source=None, sensitivity="private", metadata=None, source_locator=None):
        fields = _registration(project, owner, title, kind, source, sensitivity, metadata, source_locator)
        with connection() as conn:
            data_dir = storage._data_dir(conn, None)
        with tempfile.TemporaryDirectory(dir=data_dir) as directory:
            staged = Path(directory) / "input"
            try:
                digest, size, fallback = _stage(self.config, staged, path, url, content_b64)
            except (OSError, http.client.HTTPException) as exc:
                raise DocumentUnavailable("cannot read blob input") from exc
            if source_locator is None:
                fields = (*fields[:-1], fallback)
            with connection() as conn:
                probe = conn.execute("SELECT media_json FROM blobs WHERE body_hash = ?", (digest,)).fetchone()

            def inspect():
                try:
                    return media.probe(staged), media.page_dhashes(staged)
                except (ValueError, OSError, RuntimeError, Image.DecompressionBombError) as exc:
                    raise DocumentInvalid("input could not be decoded as a supported image or PDF") from exc

            inspected = inspect() if probe is None or probe[0] is None else None
            now = time.time()
            with connection() as conn, storage._write(conn):
                stored = conn.execute("SELECT media_json FROM blobs WHERE body_hash = ?", (digest,)).fetchone()
                bytes_stored = stored is None
                if stored is None or stored[0] is None:
                    # GC may have retired a previously inspected blob before the write.
                    info, hashes = inspected if inspected is not None else inspect()
                    if conn.execute(
                        """SELECT 1 FROM blobs WHERE media_json IS NOT NULL AND substr(body_hash, 1, 24) = ?
                           AND body_hash <> ?""", (digest[:24], digest),
                    ).fetchone():
                        raise DocumentConflict("blob ID collides with an existing blob")
                    if bytes_stored:
                        storage.store_pack_bodies(conn, None, {digest: staged}, now)
                    conn.execute("UPDATE blobs SET media_json = ?, sensitivity = ? WHERE body_hash = ?",
                                 (_json(info), sensitivity, digest))
                    conn.executemany("INSERT INTO blob_page_hashes(body_hash, page, dhash) VALUES (?, ?, ?)",
                                     ((digest, page, dhash) for page, dhash in enumerate(hashes, 1)))
                else:
                    info = json.loads(stored[0])
                    hashes = [row[0] for row in conn.execute(
                        "SELECT dhash FROM blob_page_hashes WHERE body_hash = ?", (digest,),
                    )]
                document_id, created = _register(conn, digest, info["mime"], fields, now)
                return {"blob_id": _blob_id(digest), "document_id": document_id, "sha256": digest, "size": size,
                        "mime": info["mime"], "page_count": info["page_count"],
                        **{key: info[key] for key in ("width", "height") if info.get(key) is not None},
                        "registration_created": created, "bytes_stored": bytes_stored,
                        "near_duplicates": _near_duplicates(conn, digest, hashes)}

    def link(self, conn, *, blob_id, project, owner, title, kind, source=None,
             sensitivity="private", metadata=None, source_locator=None):
        fields = _registration(project, owner, title, kind, source, sensitivity, metadata, source_locator)
        with storage._write(conn):
            digest, _, info, _ = _lookup(conn, blob_id)
            document_id, created = _register(
                conn, digest, json.loads(info)["mime"], fields, time.time(), deduplicate_unlocated=False,
            )
            return {"blob_id": blob_id, "document_id": document_id, "registration_created": created}

    def metadata(self, conn, *, blob_id):
        digest, size, info, sensitivity = _lookup(conn, blob_id)
        info = json.loads(info)
        registrations = []
        remaining = RESPONSE_LIMIT
        for doc, project, owner, title, kind, source, extra, created_at in conn.execute(
            """SELECT document_id, project, owner, title, kind, source_json, metadata_json, created_at
               FROM blob_registrations JOIN documents USING(document_id)
               WHERE body_hash = ? ORDER BY documents.rowid""", (digest,),
        ):
            item = {"document_id": doc, "project": project, "owner": owner, "title": title, "kind": kind,
                    "source": json.loads(source), "metadata": json.loads(extra), "created_at": created_at}
            remaining -= wire_size(item)
            if remaining < 0:
                raise budget_error()
            registrations.append(item)
        extractions = []
        for doc, ver, extractor, revision, model, when, count, reviews in conn.execute(
            """SELECT v.document_id, v.version_id, v.extractor, v.extractor_version, v.extraction_model,
                      v.created_at, count(*), sum(json_extract(s.page_metadata_json, '$.needs_review'))
               FROM blob_registrations r JOIN doc_versions v USING(document_id)
               JOIN doc_sections s USING(version_id)
               WHERE r.body_hash = ? AND v.raw_sha256 = r.body_hash
               AND v.extraction_selected_at IS NOT NULL AND v.version_id = (
                   SELECT winner.version_id FROM doc_versions winner WHERE winner.document_id = v.document_id
                   AND winner.raw_sha256 = v.raw_sha256
                   AND winner.extractor = v.extractor AND winner.extractor_version = v.extractor_version
                   AND winner.extraction_selected_at IS NOT NULL
                   ORDER BY winner.extraction_selected_at DESC, winner.rowid DESC LIMIT 1)
               GROUP BY v.version_id ORDER BY v.created_at DESC, v.version_id""", (digest,),
        ):
            item = {"document_id": doc, "version_id": ver, "extractor": extractor, "extractor_version": revision,
                    "model": model, "created_at": when, "pages": count, "needs_review_pages": reviews}
            remaining -= wire_size(item)
            if remaining < 0:
                raise budget_error()
            extractions.append(item)
        return _bounded({"blob_id": blob_id, "sha256": digest, "size": size, "mime": info["mime"],
                         "page_count": info["page_count"], "width": info["width"], "height": info["height"],
                         "exif": info["exif"], "pdf_info": info["pdf_info"], "sensitivity": sensitivity,
                         "registrations": registrations, "extractions": extractions,
                         "page_hashes_count": conn.execute("SELECT count(*) FROM blob_page_hashes WHERE body_hash = ?",
                                                           (digest,)).fetchone()[0]})

    def _cache_path(self, conn, digest, mime) -> Path:
        suffix = {"image/jpeg": ".jpg", "application/pdf": ".pdf"}.get(mime) or mimetypes.guess_extension(mime)
        directory = self.config.cache_dir or storage._data_dir(conn, None) / "blob_cache"
        return directory / (digest + (suffix or ".bin"))

    def materialize(self, conn, blob_id):
        digest, size, info, sensitivity = _lookup(conn, blob_id)
        mime = json.loads(info)["mime"]
        path = self._cache_path(conn, digest, mime)
        try:
            gid = grp.getgrnam("khonliang").gr_gid
        except KeyError:
            gid = os.getegid()
        try:
            path.parent.mkdir(mode=0o750, parents=True, exist_ok=True)
            directory = path.parent.stat()
            if directory.st_gid != gid:
                os.chown(path.parent, -1, gid)
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except OSError as exc:
                if exc.errno not in {errno.ENOENT, errno.ELOOP}:
                    raise
            else:
                with os.fdopen(fd, "rb") as current:
                    state = os.fstat(fd)
                    if (stat.S_ISREG(state.st_mode) and state.st_size == size and state.st_gid == gid
                            and stat.S_IMODE(state.st_mode) == 0o440
                            and hashlib.file_digest(current, "sha256").hexdigest() == digest):
                        return path, size, digest, mime, sensitivity
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
                pending = Path(tmp.name)
                try:
                    storage.copy_body(conn, digest, tmp)
                    tmp.flush()
                    if os.fstat(tmp.fileno()).st_gid != gid:
                        os.fchown(tmp.fileno(), -1, gid)
                    os.fchmod(tmp.fileno(), 0o440)
                    os.replace(pending, path)
                finally:
                    pending.unlink(missing_ok=True)
        except OSError as exc:
            raise DocumentUnavailable("cannot materialize blob cache file") from exc
        return path, size, digest, mime, sensitivity

    def locate(self, conn, *, blob_id=None, document_id=None, version_id=None):
        if document_id is not None or version_id is not None:
            document_id, digest, *_ = self._target(conn, blob_id, document_id, version_id)
            blob_id = _blob_id(digest)
        path, size, digest, mime, _ = self.materialize(conn, blob_id)
        return {"blob_id": blob_id, "path": str(path), "size": size, "sha256": digest, "mime": mime,
                **({"document_id": document_id} if document_id is not None else {})}

    def thumbnail(self, conn, *, blob_id, page=1, max_px=512):
        page = _int(page, "page", 1)
        max_px = min(_int(max_px, "max_px", 1), 1024)
        path, *_ = self.materialize(conn, blob_id)
        try:
            jpeg = media.render_page(path, page, max_px)
        except (ValueError, OSError, RuntimeError, Image.DecompressionBombError) as exc:
            raise DocumentInvalid("cannot render requested page") from exc

        with Image.open(io.BytesIO(jpeg)) as image:
            width, height = image.size
        return _bounded({"mime": "image/jpeg", "content_b64": base64.b64encode(jpeg).decode("ascii"),
                         "width": width, "height": height, "page": page})

    def unlink(self, conn, *, document_id):
        document_id = _str(document_id, "document_id", 128)
        with storage._write(conn):
            row = conn.execute("SELECT body_hash FROM blob_registrations WHERE document_id = ?", (document_id,)).fetchone()
            if row is None:
                raise DocumentNotFound("blob registration not found")
            digest = row[0]
            if conn.execute(
                "SELECT 1 FROM doc_version_holds JOIN doc_versions USING(version_id) WHERE document_id = ?",
                (document_id,),
            ).fetchone():
                raise DocumentConflict("blob registration has a held version")
            init_search(conn)
            versions = "SELECT version_id FROM doc_versions WHERE document_id = ?"
            head = storage.resolve_head(conn, document_id)
            deactivate_version(conn, head)
            conn.execute("UPDATE documents SET head_version_id = NULL WHERE document_id = ?", (document_id,))
            conn.execute(f"DELETE FROM doc_search_rows WHERE version_id IN ({versions})", (document_id,))
            conn.execute(f"DELETE FROM doc_sections WHERE version_id IN ({versions})", (document_id,))
            conn.execute("DELETE FROM doc_versions WHERE document_id = ?", (document_id,))
            conn.execute("DELETE FROM blob_registrations WHERE document_id = ?", (document_id,))
            conn.execute("DELETE FROM documents WHERE document_id = ?", (document_id,))
            remaining = conn.execute("SELECT count(*) FROM blob_registrations WHERE body_hash = ?", (digest,)).fetchone()[0]
            if not remaining:
                conn.execute("UPDATE blobs SET orphaned_at = ? WHERE body_hash = ?", (time.time(), digest))
            return {"blob_id": _blob_id(digest), "document_id": document_id, "refcount": remaining}

    def gc(self, conn, *, dry_run=True, grace_seconds=604800):
        if type(dry_run) is not bool:
            raise DocumentInvalid("dry_run must be a boolean")
        grace_seconds = _int(grace_seconds, "grace_seconds", 0)
        with storage._write(conn):
            rows = conn.execute(
                """SELECT body_hash, size, orphaned_at, json_extract(media_json, '$.mime') FROM blobs
                   WHERE orphaned_at <= ? AND NOT EXISTS (
                       SELECT 1 FROM blob_registrations r WHERE r.body_hash = blobs.body_hash)
                   ORDER BY orphaned_at, body_hash LIMIT 5001""", (time.time() - grace_seconds,),
            ).fetchall()
            # Bound the transaction as well as its response. Repeat non-dry runs to drain a backlog.
            items = [{"blob_id": _blob_id(digest), "size": size, "orphaned_at": orphaned}
                     for digest, size, orphaned, _ in rows[:5000]]
            result = _bounded({"candidates": items, "deleted": [] if dry_run else items, "dry_run": dry_run,
                               **({"truncated": True} if len(rows) > len(items) else {})})
            if dry_run:
                return result
            packs = {}
            for digest, _, _, mime in rows[:5000]:
                for key, path in conn.execute(
                    """SELECT p.pack_key, p.path_or_uri FROM blob_locations l JOIN packs p USING(pack_key)
                       WHERE l.body_hash = ? AND p.tier = 'local'""", (digest,),
                ):
                    packs[key] = path
                self._cache_path(conn, digest, mime).unlink(missing_ok=True)
                conn.execute("DELETE FROM blob_page_hashes WHERE body_hash = ?", (digest,))
                conn.execute("UPDATE blobs SET media_json = NULL, sensitivity = NULL, orphaned_at = NULL WHERE body_hash = ?",
                             (digest,))
            removed = {}
            for key, path in packs.items():
                if self._retire_pack(conn, key):
                    removed[key] = path
        # Only delete files after catalog commit. Recheck under the writer lock
        # because a deterministic pack key can be reused by a concurrent put.
        if removed:
            with storage._write(conn):
                for key, path in removed.items():
                    if not conn.execute("SELECT 1 FROM packs WHERE pack_key = ?", (key,)).fetchone():
                        Path(path).unlink(missing_ok=True)
        return result

    @staticmethod
    def _retire_pack(conn, key):
        # Packs are immutable. Never remove just a member's catalog row when
        # any member is retained; the footer must remain rebuildable.
        if conn.execute(
            """SELECT 1 FROM blob_locations l JOIN blobs b USING(body_hash) WHERE l.pack_key = ? AND (
                   b.media_json IS NOT NULL OR EXISTS (SELECT 1 FROM doc_sections s WHERE s.body_hash = b.body_hash)
                   OR EXISTS (SELECT 1 FROM blob_locations other WHERE other.body_hash = b.body_hash
                              AND other.pack_key <> l.pack_key)) LIMIT 1""", (key,),
        ).fetchone():
            return False
        hashes = conn.execute("SELECT body_hash FROM blob_locations WHERE pack_key = ?", (key,)).fetchall()
        conn.execute("DELETE FROM blob_locations WHERE pack_key = ?", (key,))
        conn.executemany("DELETE FROM blobs WHERE body_hash = ?", hashes)
        conn.execute("DELETE FROM packs WHERE pack_key = ?", (key,))
        return True

    def _target(self, conn, blob_id, document_id, version_id=None):
        if (blob_id is None) == (document_id is None):
            raise DocumentInvalid("provide exactly one of blob_id, document_id")
        if document_id is not None:
            column, value = "d.document_id", _str(document_id, "document_id", 128)
        else:
            column, value = "r.body_hash", _lookup(conn, blob_id)[0]
        if version_id is not None:
            _str(version_id, "version_id", 128)
        row = conn.execute(
            f"""SELECT d.document_id, r.body_hash, d.head_version_id, d.source_locator,
                       json_extract(b.media_json, '$.page_count')
                FROM blob_registrations r JOIN documents d USING(document_id) JOIN blobs b USING(body_hash)
                WHERE {column} = ? AND (? IS NULL OR EXISTS (
                    SELECT 1 FROM doc_versions v WHERE v.document_id = d.document_id AND v.version_id = ?
                    AND v.raw_sha256 = r.body_hash)) ORDER BY d.rowid LIMIT 1""", (value, version_id, version_id),
        ).fetchone()
        if row is None:
            raise DocumentNotFound("blob registration or pinned version not found")
        return row

    @staticmethod
    def _latest(conn, document_id, digest, extractor, extractor_version):
        return conn.execute(
            """SELECT version_id, created_at, extraction_model FROM doc_versions
               WHERE document_id = ? AND raw_sha256 = ? AND extractor = ? AND extractor_version = ?
               AND extraction_selected_at IS NOT NULL ORDER BY extraction_selected_at DESC, rowid DESC LIMIT 1""",
            (document_id, digest, extractor, extractor_version),
        ).fetchone()

    @staticmethod
    def _page_rows(conn, version_id):
        return conn.execute(
            """SELECT ordinal, heading, body_hash, body_bytes, page_metadata_json FROM doc_sections
               WHERE version_id = ? ORDER BY ordinal""", (version_id,),
        )

    def publish(self, conn, *, extractor, extractor_version, model, pages, blob_id=None, document_id=None,
                version_id=None):
        _str(extractor, "extractor", 128)
        _str(extractor_version, "extractor_version", 128)
        _str(model, "model", 256)
        if extractor == "raw":
            raise DocumentInvalid("extractor name 'raw' is reserved")
        if not isinstance(pages, list) or not pages:
            raise DocumentInvalid("pages must be a nonempty array")
        with storage._write(conn):
            doc, digest, head, locator, count = self._target(conn, blob_id, document_id, version_id)
            incoming = {}
            missing = {}
            input_size = 0
            for page in pages:
                if not isinstance(page, dict):
                    raise DocumentInvalid("each page must be an object")
                number = _int(page.get("page_no"), "page_no", 1, count)
                if number in incoming:
                    raise DocumentInvalid("duplicate page_no")
                text = page.get("text")
                if not isinstance(text, str) or type(page.get("needs_review")) is not bool:
                    raise DocumentInvalid("page text and needs_review are required")
                confidence = page.get("confidence")
                if confidence is not None and (type(confidence) not in (int, float)
                                               or isinstance(confidence, float) and not math.isfinite(confidence)):
                    raise DocumentInvalid("confidence must be a finite number")
                for key in ("script_hint", "review_reason"):
                    if page.get(key) is not None and (not isinstance(page[key], str) or len(page[key]) > 4096):
                        raise DocumentInvalid(f"{key} must be a string of at most 4096 characters")
                metadata = _json({**{key: page[key] for key in _PAGE_FIELDS if page.get(key) is not None}, "model": model})
                body = text.encode("utf-8")
                input_size += len(body) + len(metadata.encode())
                if input_size > RESPONSE_LIMIT:
                    raise budget_error()
                body_hash = hashlib.sha256(body).hexdigest()
                if body_hash not in missing and not conn.execute(
                    "SELECT 1 FROM blobs WHERE body_hash = ?", (body_hash,),
                ).fetchone():
                    missing[body_hash] = body
                incoming[number] = body_hash, len(body), metadata
            latest = self._latest(conn, doc, digest, extractor, extractor_version)
            union = {int(heading[5:]): (body_hash, size, metadata)
                     for _, heading, body_hash, size, metadata in self._page_rows(conn, latest[0])} if latest else {}
            union.update(incoming)
            entries = sorted(union.items())
            tree = hashlib.sha256()
            tree.update(_json(model).encode())
            for entry in entries:
                tree.update(_json(entry).encode())
            root = tree.hexdigest()
            prior = conn.execute(
                """SELECT version_id FROM doc_versions WHERE document_id = ? AND tree_hash = ? AND raw_sha256 = ?
                   AND extractor = ? AND extractor_version = ? AND source_locator IS ?""",
                (doc, root, digest, extractor, extractor_version, locator),
            ).fetchone()
            version = prior[0] if prior else f"ver_{secrets.token_hex(12)}"
            result = _bounded({"document_id": doc, "version_id": version, "created": prior is None,
                               "sections": [{"page_no": number, "ordinal": ordinal, "body_hash": body_hash}
                                            for ordinal, (number, (body_hash, _, _)) in enumerate(entries)]})
            now = time.time()
            if prior is None:
                conn.execute(
                    """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256, extractor,
                           extractor_version, source_locator, created_at, extraction_model, extraction_selected_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (version, doc, root, digest, extractor, extractor_version, locator, now, model, now),
                )
                if missing:
                    storage.store_pack_bodies(conn, None, missing, now)
                conn.executemany(
                    """INSERT INTO doc_sections(version_id, ordinal, parent_ordinal, level, heading, heading_path_json,
                           sibling_ordinal, body_hash, subtree_hash, body_bytes, subtree_bytes, page_metadata_json)
                       VALUES (?, ?, NULL, 1, ?, ?, 1, ?, ?, ?, ?, ?)""",
                    ((version, ordinal, f"Page {number}", _json([{"label": f"Page {number}", "level": 1, "ordinal": 1}]),
                      body_hash, hashlib.sha256(_json([number, body_hash]).encode()).hexdigest(), size, size, metadata)
                     for ordinal, (number, (body_hash, size, metadata)) in enumerate(entries)),
                )
            elif latest is None or version != latest[0]:
                conn.execute("UPDATE doc_versions SET extraction_selected_at = ? WHERE version_id = ?", (now, version))
            if version != head:
                conn.execute("UPDATE documents SET head_version_id = ?, updated_at = ? WHERE document_id = ?",
                             (version, now, doc))
                index_version(conn, version, head)
            return result

    def extraction(self, conn, *, extractor, extractor_version, pages=None, blob_id=None, document_id=None,
                   version_id=None):
        _str(extractor, "extractor", 128)
        _str(extractor_version, "extractor_version", 128)
        doc, digest, _, _, count = self._target(conn, blob_id, document_id, version_id)
        wanted = None
        if pages is not None:
            if not isinstance(pages, list) or not pages:
                raise DocumentInvalid("pages must be a nonempty array of page numbers")
            wanted = {_int(page, "page_no", 1, count) for page in pages}
        latest = self._latest(conn, doc, digest, extractor, extractor_version)
        if latest is None:
            raise DocumentNotFound("extraction not found")
        version, created_at, model = latest
        records, sections = [], []
        remaining = RESPONSE_LIMIT
        for ordinal, heading, digest, size, metadata in self._page_rows(conn, version):
            number = int(heading[5:])
            if wanted is not None and number not in wanted:
                continue
            if size > remaining:
                raise budget_error()
            item = {"page_no": number, "text": storage.read_body(conn, digest).decode("utf-8"), **json.loads(metadata)}
            remaining -= wire_size(item)
            if remaining < 0:
                raise budget_error()
            records.append(item)
            sections.append({"page_no": number, "ordinal": ordinal, "body_hash": digest})
        if not records:
            raise DocumentNotFound("requested pages not found in extraction")
        return _bounded({"document_id": doc, "version_id": version, "created": False, "created_at": created_at,
                         "model": model, "sections": sections, "pages": records})
