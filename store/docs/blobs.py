"""Binary registrations, materialization, and immutable per-page OCR versions."""

from __future__ import annotations

import base64
import errno
import fcntl
import grp
import hashlib
import http.client
import io
import ipaddress
import json
import logging
import math
import mimetypes
import os
import re
import secrets
import shutil
import socket
import sqlite3
import stat
import tempfile
import threading
import time
from collections import OrderedDict
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from PIL import Image

from store.schema import artifact_source_blob_sql
from store.artifacts import artifact_error
from store.sensitivity import PRIVATE, private_view

from . import DocumentConflict, DocumentError, DocumentInvalid, DocumentNotFound, DocumentUnavailable
from . import extractions, media, storage
from .packs import prepare_file_pack, restore_file_pack
from .retrieve import budget_error, wire_size
from .search import deactivate_version, init_search

logger = logging.getLogger(__name__)

MIB = 1024 * 1024
_STAGING_PREFIX = "blob-stage-"
_STALE_STAGE_SECONDS = 3600
_PACK_NAME = re.compile(r"([0-9a-f]{64})\.pack")
RESPONSE_LIMIT = 2 * MIB
_KINDS = {"scan", "pdf", "map", "photo", "render"}
_SENSITIVITIES = {"public", "private"}
_ID = re.compile(r"blob_([0-9a-f]{24})")
_SOURCE_FIELDS = {"url", "repository", "citation", "accessed_at"}
_PAGE_FIELDS = ("confidence", "needs_review", "script_hint", "review_reason", "low_confidence_words")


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


@contextmanager
def _staging_file(directory: Path):
    with tempfile.TemporaryDirectory(dir=directory, prefix=_STAGING_PREFIX) as name:
        fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            yield Path(name) / "input"
        finally:
            os.close(fd)


def _file_database(conn) -> Path | None:
    return next((Path(path) for _, name, path in conn.execute("PRAGMA database_list")
                 if name == "main" and path), None)


def _stale_file(path: Path, cutoff: float) -> bool:
    try:
        state = path.lstat()
    except FileNotFoundError:
        return False
    return stat.S_ISREG(state.st_mode) and state.st_mtime < cutoff


def _stage(config: BlobConfig, destination: Path, path, url, content_b64):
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
        return digest, size, locator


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
    if existing is not None:
        return existing[0], False
    conn.execute(
        """UPDATE blobs SET orphaned_at = NULL, sensitivity = CASE
               WHEN ? = 'private' THEN 'private' ELSE coalesce(sensitivity, ?) END WHERE body_hash = ?""",
        (sensitivity, sensitivity, digest),
    )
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
           VALUES (?, ?, ?, ?, ?, ?)""",
        (document_id, digest, kind, sensitivity, source, metadata),
    )
    choices = extractions.selections(conn, digest)
    if choices:
        extractions.sync_registration(conn, document_id, version_id, locator, choices, now)
    return document_id, True


def _validate_low_confidence_words(words, length):
    if not isinstance(words, list) or len(words) > 50:
        raise DocumentInvalid("low_confidence_words must be an array of at most 50 words")

    def bounded_string(value):
        return isinstance(value, str) and len(value) <= 64

    for word in words:
        if not isinstance(word, dict) or word.keys() != {"text", "prob", "start", "end", "alternatives"}:
            raise DocumentInvalid("low_confidence_words items require text, prob, start, end, and alternatives")
        text, probability = word["text"], word["prob"]
        start, end, alternatives = word["start"], word["end"], word["alternatives"]
        if not bounded_string(text) or not text:
            raise DocumentInvalid("low_confidence_words text must be a nonempty string of at most 64 characters")
        if type(probability) not in (int, float) or not 0 <= probability <= 1:
            raise DocumentInvalid("low_confidence_words prob must be a number from 0 through 1")
        if type(start) is not int or type(end) is not int or not 0 <= start < end <= length:
            raise DocumentInvalid("low_confidence_words spans must be valid character offsets in page text")
        if not isinstance(alternatives, list) or len(alternatives) > 5 or not all(map(bounded_string, alternatives)):
            raise DocumentInvalid("low_confidence_words alternatives must be up to 5 strings of at most 64 characters")


def _near_duplicates(conn, digest, hashes) -> list[dict]:
    if not hashes:
        return []
    from heapq import nsmallest

    # At Hamming distance <= 6 at least one of four bands differs by
    # no more than a single bit. Only score those indexed candidates.
    numbers = {int(value, 16) for value in hashes}
    params = []
    for shift in (48, 32, 16, 0):
        bands = {(value >> shift) & 0xffff for value in numbers}
        neighbors = bands | {band ^ (1 << bit) for band in bands for bit in range(16)}
        params.append(_json([f"{value:04x}" for value in neighbors]))
    indexed = " UNION ".join(
        f"""SELECT body_hash, page, dhash FROM blob_page_hashes
            WHERE substr(dhash, {start}, 4) IN (SELECT value FROM json_each(?))"""
        for start in (1, 5, 9, 13)
    )

    def matches():
        for other, page, dhash in conn.execute(
            f"""SELECT p.body_hash, p.page, p.dhash FROM ({indexed}) p JOIN blobs b USING(body_hash)
                WHERE p.body_hash <> ? AND b.orphaned_at IS NULL""", (*params, digest),
        ):
            value = int(dhash, 16)
            distance = min((candidate ^ value).bit_count() for candidate in numbers)
            if distance <= 6:
                yield distance, other, page

    return [{"blob_id": _blob_id(other), "page": page, "distance": distance}
            for distance, other, page in nsmallest(100, matches())]


class BlobStore:
    def __init__(self, config: BlobConfig):
        self.config = config
        self._cache_lock = threading.Lock()
        self._verified = OrderedDict()
        try:
            self._cache_gid = grp.getgrnam("khonliang").gr_gid
        except KeyError:
            self._cache_gid = os.getegid()

    def cleanup_startup(self, connection):
        """Recover file-backed blob storage after interrupted publication."""
        with connection() as conn:
            database = _file_database(conn)
        if database is None:
            return {}
        cutoff = time.time() - _STALE_STAGE_SECONDS
        directory = database.parent
        pack_dir = directory / "doc-packs"
        if pack_dir.is_dir():
            stale = [(path, _PACK_NAME.fullmatch(path.name)) for path in pack_dir.iterdir()
                     if (path.suffix == ".pack" or path.name.startswith(".writing-")) and _stale_file(path, cutoff)]
            if stale:
                with connection() as conn, storage._write(conn):
                    for path, match in stale:
                        if not _stale_file(path, cutoff):
                            continue
                        if match is not None:
                            self._remove_uncataloged_pack(conn, match[1], path)
                        elif path.name.startswith(".writing-"):
                            path.unlink(missing_ok=True)

        for path in directory.glob(f"{_STAGING_PREFIX}*"):
            try:
                fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            except OSError as exc:
                if exc.errno in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
                    continue
                raise
            try:
                if os.fstat(fd).st_mtime >= cutoff:
                    continue
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                shutil.rmtree(path)
            except FileNotFoundError:
                pass
            finally:
                os.close(fd)
        return {}

    def put(self, connection, *, project, owner, title, kind, path=None, url=None, content_b64=None,
            source=None, sensitivity="private", metadata=None, source_locator=None, allow_private=True):
        fields = _registration(project, owner, title, kind, source, sensitivity if allow_private else "private",
                               metadata, source_locator)
        with connection() as conn:
            database = _file_database(conn)
        if database is None:
            raise DocumentInvalid("binary blobs require a file-backed database")
        with _staging_file(database.parent) as staged:
            try:
                hasher, size, fallback = _stage(self.config, staged, path, url, content_b64)
            except (OSError, http.client.HTTPException) as exc:
                raise DocumentUnavailable("cannot read blob input") from exc
            digest = hasher.hexdigest()
            if source_locator is None:
                fields = (*fields[:-1], fallback)
            with connection() as conn:
                stored = conn.execute("SELECT media_json FROM blobs WHERE body_hash = ?", (digest,)).fetchone()
            inspected = prepared = None
            try:
                while True:
                    if (stored is None or stored[0] is None) and inspected is None:
                        try:
                            inspected = media.probe(staged), media.page_dhashes(staged)
                        except (ValueError, OSError, RuntimeError, Image.DecompressionBombError) as exc:
                            raise DocumentInvalid("input could not be decoded as a supported image or PDF") from exc
                    if stored is None and prepared is None:
                        prepared = prepare_file_pack(database.parent, staged, hasher, size)
                    now = time.time()
                    with connection() as conn, storage._write(conn):
                        stored = conn.execute(
                            "SELECT media_json, sensitivity FROM blobs WHERE body_hash = ?", (digest,),
                        ).fetchone()
                        if ((stored is None and prepared is None)
                                or (stored is not None and stored[0] is None and inspected is None)):
                            # GC changed the catalog; stage whatever is now missing outside the lock.
                            continue
                        bytes_stored = stored is None
                        effective = None if bytes_stored else stored[1]
                        if bytes_stored or stored[0] is None:
                            info, hashes = inspected
                            if conn.execute(
                                """SELECT 1 FROM blobs WHERE media_json IS NOT NULL AND substr(body_hash, 1, 24) = ?
                                   AND body_hash <> ?""", (digest[:24], digest),
                            ).fetchone():
                                raise DocumentConflict("blob ID collides with an existing blob")
                            if bytes_stored:
                                pack, entries = prepared
                                if not Path(pack.path_or_uri).exists():
                                    restore_file_pack(pack, staged)
                                storage.publish_pack(conn, pack, entries, now)
                            retired = conn.execute(
                                "DELETE FROM retired_blob_sensitivity WHERE body_hash = ? RETURNING sensitivity",
                                (digest,),
                            ).fetchone()
                            if retired is not None:
                                effective = retired[0]
                            conn.execute("UPDATE blobs SET media_json = ? WHERE body_hash = ?", (_json(info), digest))
                            conn.executemany("INSERT INTO blob_page_hashes(body_hash, page, dhash) VALUES (?, ?, ?)",
                                             ((digest, page, dhash) for page, dhash in enumerate(hashes, 1)))
                        else:
                            info = json.loads(stored[0])
                            if allow_private:
                                hashes = [row[0] for row in conn.execute(
                                    "SELECT dhash FROM blob_page_hashes WHERE body_hash = ?", (digest,),
                                )]
                        if effective is not None and (not allow_private or effective == "private"):
                            fields = (*fields[:5], effective, *fields[6:])
                        document_id, created = _register(conn, digest, info["mime"], fields, now)
                        break
            except BaseException:
                if prepared is not None:
                    try:
                        with connection() as conn, storage._write(conn):
                            self._remove_uncataloged_pack(conn, prepared[0].key, prepared[0].path_or_uri)
                    except (DocumentError, OSError, sqlite3.Error):
                        logger.warning("cannot clean up an unpublished blob pack", exc_info=True)
                raise
        result = {"blob_id": _blob_id(digest), "document_id": document_id, "sha256": digest, "size": size,
                  "mime": info["mime"], "page_count": info["page_count"],
                  **{key: info[key] for key in ("width", "height") if info.get(key) is not None},
                  "registration_created": created, "bytes_stored": bytes_stored, "near_duplicates": []}
        if allow_private and hashes:
            try:
                with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as reader:
                    result["near_duplicates"] = _near_duplicates(reader, digest, hashes)
            except sqlite3.OperationalError:
                logger.warning("near-duplicate lookup failed after blob commit", exc_info=True)
                result["near_duplicates_error"] = "near-duplicate lookup unavailable"
        return result

    def link(self, conn, *, blob_id, project, owner, title, kind, source=None,
             sensitivity=None, metadata=None, source_locator=None, allow_private=True):
        with storage._write(conn):
            digest, _, info, effective = _lookup(conn, blob_id)
            if not allow_private and effective != "public":
                raise DocumentNotFound("blob not found")
            if allow_private and sensitivity is not None and _str(sensitivity, "sensitivity") not in _SENSITIVITIES:
                raise DocumentInvalid("sensitivity must be public or private")
            label = "private" if allow_private and sensitivity == "private" else effective
            fields = _registration(project, owner, title, kind, source, label, metadata, source_locator)
            document_id, created = _register(
                conn, digest, json.loads(info)["mime"], fields, time.time(), deduplicate_unlocated=False,
            )
            return {"blob_id": blob_id, "document_id": document_id, "registration_created": created}

    def set_sensitivity(self, conn, *, blob_id, sensitivity, reason, project=None, principal, origin):
        if _str(sensitivity, "sensitivity") not in _SENSITIVITIES:
            raise DocumentInvalid("sensitivity must be public or private")
        _str(reason, "reason")
        if not reason.strip():
            raise DocumentInvalid("reason must not be blank")
        if project is not None:
            _str(project, "project")
        with storage._write(conn):
            digest, *_ = _lookup(conn, blob_id)
            now = time.time()
            rows = conn.execute(
                """INSERT INTO blob_sensitivity_ledger
                   (blob_id, document_id, project, principal, origin, changed_at, old_sensitivity, new_sensitivity, reason)
                   SELECT ?, r.document_id, d.project, ?, ?, ?, r.sensitivity, ?, ?
                   FROM blob_registrations r JOIN documents d USING(document_id)
                   WHERE r.body_hash = ? AND (? IS NULL OR d.project = ?)""",
                (blob_id, principal, origin, now, sensitivity, reason, digest, project, project),
            ).rowcount
            if not rows:
                raise DocumentNotFound("no registrations for blob in scope")
            conn.execute(
                """UPDATE blob_registrations SET sensitivity = ? WHERE body_hash = ?
                   AND (? IS NULL OR document_id IN (SELECT document_id FROM documents WHERE project = ?))""",
                (sensitivity, digest, project, project),
            )
            effective = self._refresh_sensitivity(conn, digest)
        return {"blob_id": blob_id, "sensitivity": effective, "registrations": rows}

    @staticmethod
    def _refresh_sensitivity(conn, digest):
        row = conn.execute(
            """UPDATE blobs SET sensitivity = CASE WHEN EXISTS (
                SELECT 1 FROM blob_registrations WHERE body_hash = ? AND sensitivity = 'private'
            ) THEN 'private' ELSE 'public' END WHERE body_hash = ? RETURNING sensitivity""",
            (digest, digest),
        ).fetchone()
        return row[0]

    def metadata(self, conn, *, blob_id, allow_private=True):
        digest, size, info, sensitivity = _lookup(conn, blob_id)
        hidden = not allow_private and sensitivity == "private"
        info = json.loads(info)
        registrations = []
        remaining = RESPONSE_LIMIT
        for doc, project, owner, title, kind, source, extra, created_at in conn.execute(
            """SELECT document_id, project, owner, title, kind, source_json, metadata_json, created_at
               FROM blob_registrations JOIN documents USING(document_id)
               WHERE body_hash = ? ORDER BY documents.rowid""", (digest,),
        ):
            item = {"document_id": doc, "project": project, "kind": kind}
            if hidden:
                item = private_view(item, keep=("document_id", "project", "kind"),
                                    hide=("title", "owner", "source", "metadata"))
            else:
                item.update(owner=owner, title=title, source=json.loads(source), metadata=json.loads(extra),
                            created_at=created_at)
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
            if hidden:
                item = private_view(item, keep=("document_id", "version_id", "pages"),
                                    hide=("extractor", "extractor_version", "model"))
            remaining -= wire_size(item)
            if remaining < 0:
                raise budget_error()
            extractions.append(item)
        derived = []
        source = artifact_source_blob_sql("a.metadata")
        for doc, project, version, artifact, kind, model, created_at in conn.execute(
            f"""SELECT document_id, project, version_id, artifact_id, kind, model, created_at FROM (
                    SELECT d.document_id, d.project, v.version_id, a.id AS artifact_id,
                           a.kind, json_extract(a.metadata, '$.model') AS model, d.created_at,
                           row_number() OVER (PARTITION BY d.document_id ORDER BY a.rowid DESC) AS choice
                    FROM artifacts a JOIN doc_version_sources s ON s.raw_artifact_id = a.id
                    JOIN doc_versions v USING(version_id)
                    JOIN documents d ON d.document_id = v.document_id AND d.head_version_id = v.version_id
                    WHERE ({source}) = ?
                ) WHERE choice = 1 ORDER BY created_at, document_id""", (blob_id,),
        ):
            item = {"document_id": doc, "project": project, "version_id": version, "artifact_id": artifact,
                    "kind": kind, "model": model, "created_at": created_at}
            if hidden:
                item = private_view(item, keep=("document_id", "version_id", "artifact_id", "kind", "project"),
                                    hide=("model",))
            remaining -= wire_size(item)
            if remaining < 0:
                raise budget_error()
            derived.append(item)
        return _bounded({"blob_id": blob_id, "sha256": digest, "size": size, "mime": info["mime"],
                         "page_count": info["page_count"], "width": info["width"], "height": info["height"],
                         "exif": None if hidden else info["exif"], "pdf_info": None if hidden else info["pdf_info"],
                         "sensitivity": sensitivity, **(PRIVATE if hidden else {}),
                         "registrations": registrations, "extractions": extractions, "derived": derived,
                         "page_hashes_count": conn.execute("SELECT count(*) FROM blob_page_hashes WHERE body_hash = ?",
                                                           (digest,)).fetchone()[0]})

    def _cache_path(self, conn, digest, mime) -> Path:
        suffix = {"image/jpeg": ".jpg", "application/pdf": ".pdf"}.get(mime) or mimetypes.guess_extension(mime)
        directory = self.config.cache_dir or storage._data_dir(conn, None) / "blob_cache"
        return directory / (digest + (suffix or ".bin"))

    @staticmethod
    def _fingerprint(state):
        return (state.st_dev, state.st_ino, state.st_size, state.st_mtime_ns, state.st_ctime_ns,
                state.st_mode, state.st_gid)

    def _remember_cache(self, path, fingerprint):
        with self._cache_lock:
            self._verified[path] = fingerprint
            self._verified.move_to_end(path)
            if len(self._verified) > 1024:
                self._verified.popitem(last=False)

    def _cache_hit(self, path, digest, size):
        try:
            state = path.lstat()
        except FileNotFoundError:
            return False
        if (not stat.S_ISREG(state.st_mode) or state.st_size != size or state.st_gid != self._cache_gid
                or stat.S_IMODE(state.st_mode) != 0o440):
            return False
        fingerprint = self._fingerprint(state)
        with self._cache_lock:
            if self._verified.get(path) == fingerprint:
                self._verified.move_to_end(path)
                return True
        # Verify pre-existing files once per server process, outside the Store lock.
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except OSError as exc:
            if exc.errno in {errno.ENOENT, errno.ELOOP}:
                return False
            raise
        with os.fdopen(fd, "rb") as current:
            if (self._fingerprint(os.fstat(fd)) != fingerprint
                    or hashlib.file_digest(current, "sha256").hexdigest() != digest
                    or self._fingerprint(os.fstat(fd)) != fingerprint):
                return False
        self._remember_cache(path, fingerprint)
        return True

    def materialize(self, connection, blob_id, *, allow_private=True):
        def check_access(sensitivity):
            if not allow_private and sensitivity != "public":
                raise PermissionError("private blob")

        with connection() as conn:
            digest, size, info, sensitivity = _lookup(conn, blob_id)
            check_access(sensitivity)
            mime = json.loads(info)["mime"]
            path = self._cache_path(conn, digest, mime)
        try:
            if self._cache_hit(path, digest, size):
                return path, size, digest, mime, sensitivity
            with connection() as conn:
                span = storage.body_span(conn, digest)
            path.parent.mkdir(mode=0o750, parents=True, exist_ok=True)
            if path.parent.stat().st_gid != self._cache_gid:
                os.chown(path.parent, -1, self._cache_gid)
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
                pending = Path(tmp.name)
                try:
                    storage.copy_body(span, digest, tmp)
                    tmp.flush()
                    if os.fstat(tmp.fileno()).st_gid != self._cache_gid:
                        os.fchown(tmp.fileno(), -1, self._cache_gid)
                    os.fchmod(tmp.fileno(), 0o440)
                    # Do not repopulate the cache if collection ran while copying.
                    with connection() as conn:
                        sensitivity = _lookup(conn, blob_id)[3]
                        if allow_private or sensitivity == "public":
                            os.replace(pending, path)
                            self._remember_cache(path, self._fingerprint(os.fstat(tmp.fileno())))
                finally:
                    pending.unlink(missing_ok=True)
        except OSError as exc:
            raise DocumentUnavailable("cannot materialize blob cache file") from exc
        check_access(sensitivity)
        return path, size, digest, mime, sensitivity

    def locate(self, connection, *, blob_id=None, document_id=None, version_id=None, allow_private=True):
        if document_id is not None or version_id is not None:
            with connection() as conn:
                document_id, digest, *_ = self._target(conn, blob_id, document_id, version_id)
            blob_id = _blob_id(digest)
        ids = {"blob_id": blob_id, **({"document_id": document_id} if document_id is not None else {})}
        if allow_private:
            path, size, digest, mime, sensitivity = self.materialize(connection, blob_id)
        else:
            with connection() as conn:
                digest, size, info, sensitivity = _lookup(conn, blob_id)
            if sensitivity != "public":
                return {**ids, **PRIVATE, **artifact_error("forbidden", "private blob"), "path": None, "url": None}
            path, mime = None, json.loads(info)["mime"]
        return {**ids, "path": str(path) if path is not None else None, "size": size, "sha256": digest,
                "mime": mime, "sensitivity": sensitivity}

    def thumbnail(self, connection, *, blob_id, page=1, max_px=512, allow_private=True):
        page = _int(page, "page", 1)
        max_px = min(_int(max_px, "max_px", 1), 1024)
        try:
            path, *_ = self.materialize(connection, blob_id, allow_private=allow_private)
        except PermissionError:
            return {"blob_id": blob_id, "page": page, "content_b64": None, **PRIVATE,
                    **artifact_error("forbidden", "private blob")}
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
            row = conn.execute(
                "SELECT body_hash FROM blob_registrations WHERE document_id = ?", (document_id,),
            ).fetchone()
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
            orphaned_at = time.time()
            conn.execute(
                f"""UPDATE blobs SET orphaned_at = ? WHERE media_json IS NULL AND body_hash IN (
                        SELECT s.body_hash FROM doc_sections s WHERE s.version_id IN ({versions})
                    ) AND NOT EXISTS (
                        SELECT 1 FROM doc_sections s JOIN doc_versions v USING(version_id)
                        WHERE s.body_hash = blobs.body_hash AND v.document_id <> ?)""",
                (orphaned_at, document_id, document_id),
            )
            deactivate_version(conn, head)
            conn.execute("UPDATE documents SET head_version_id = NULL WHERE document_id = ?", (document_id,))
            conn.execute(f"DELETE FROM doc_search_rows WHERE version_id IN ({versions})", (document_id,))
            conn.execute(f"DELETE FROM doc_sections WHERE version_id IN ({versions})", (document_id,))
            conn.execute("DELETE FROM doc_versions WHERE document_id = ?", (document_id,))
            conn.execute("DELETE FROM blob_registrations WHERE document_id = ?", (document_id,))
            conn.execute("DELETE FROM documents WHERE document_id = ?", (document_id,))
            remaining = conn.execute("SELECT count(*) FROM blob_registrations WHERE body_hash = ?", (digest,)).fetchone()[0]
            if not remaining:
                conn.execute("UPDATE blobs SET orphaned_at = ? WHERE body_hash = ?", (orphaned_at, digest))
            # Removing a private registration is not a declassification.
            return {"blob_id": _blob_id(digest), "document_id": document_id, "refcount": remaining}

    def gc(self, conn, *, dry_run=True, grace_seconds=604800):
        if type(dry_run) is not bool:
            raise DocumentInvalid("dry_run must be a boolean")
        cutoff = time.time() - _int(grace_seconds, "grace_seconds", 0)
        with storage._write(conn):
            rows = conn.execute(
                """SELECT body_hash, size, orphaned_at, json_extract(media_json, '$.mime') FROM blobs
                   WHERE media_json IS NOT NULL AND orphaned_at <= ? AND NOT EXISTS (
                       SELECT 1 FROM blob_registrations r WHERE r.body_hash = blobs.body_hash)
                   ORDER BY orphaned_at, body_hash LIMIT 4001""", (cutoff,),
            ).fetchall()
            # Report text members only from packs that can be swept in full.
            # A ready but still-blocked member must not starve later packs.
            section_rows = conn.execute(
                """SELECT b.body_hash, b.size, b.orphaned_at, l.pack_key, p.path_or_uri
                   FROM blobs b JOIN blob_locations l USING(body_hash) JOIN packs p USING(pack_key)
                   WHERE b.media_json IS NULL AND b.orphaned_at <= ? AND l.tier = 'local'
                   AND NOT EXISTS (
                       SELECT 1 FROM blob_locations member JOIN blobs mb USING(body_hash)
                       WHERE member.pack_key = l.pack_key AND (
                           mb.media_json IS NOT NULL OR mb.orphaned_at IS NULL OR mb.orphaned_at > ?
                           OR EXISTS (SELECT 1 FROM doc_sections s WHERE s.body_hash = mb.body_hash)
                           OR EXISTS (SELECT 1 FROM blob_locations other WHERE other.body_hash = mb.body_hash
                                      AND other.pack_key <> l.pack_key)))
                   ORDER BY l.pack_key, b.body_hash LIMIT 2001""", (cutoff, cutoff),
            ).fetchall()
            items = [{"blob_id": _blob_id(digest), "size": size, "orphaned_at": orphaned}
                     for digest, size, orphaned, _ in rows[:4000]]
            # Sweep whole packs even if the response only samples part of the last pack.
            packs = {key: path for _, _, _, key, path in section_rows[:2000]}
            sections = [{"body_hash": digest, "size": size, "orphaned_at": orphaned}
                        for digest, size, orphaned, _, _ in section_rows[:2000]]
            result = {"candidates": items, "deleted": [] if dry_run else items, "dry_run": dry_run}
            if sections:
                result.update(section_candidates=sections, section_deleted=[] if dry_run else sections)
            if len(rows) > len(items) or len(section_rows) > len(sections):
                result["truncated"] = True
            _bounded(result)
            if dry_run:
                return result
            for digest, _, _, mime in rows[:4000]:
                for key, path in conn.execute(
                    """SELECT p.pack_key, p.path_or_uri FROM blob_locations l JOIN packs p USING(pack_key)
                       WHERE l.body_hash = ? AND p.tier = 'local'""", (digest,),
                ):
                    packs[key] = path
                cache = self._cache_path(conn, digest, mime)
                cache.unlink(missing_ok=True)
                with self._cache_lock:
                    self._verified.pop(cache, None)
                conn.execute("DELETE FROM blob_page_hashes WHERE body_hash = ?", (digest,))
                conn.execute(
                    """INSERT OR REPLACE INTO retired_blob_sensitivity
                       SELECT body_hash, sensitivity FROM blobs WHERE body_hash = ?""", (digest,),
                )
                conn.execute("UPDATE blobs SET media_json = NULL, sensitivity = NULL WHERE body_hash = ?", (digest,))
            removed = {key: path for key, path in packs.items() if self._retire_pack(conn, key, cutoff)}
            if sections:
                result["section_deleted"] = [item for item, row in zip(sections, section_rows) if row[3] in removed]
        # Only delete files after catalog commit. Recheck under the writer lock
        # because a deterministic pack key can be reused by a concurrent put.
        if removed:
            with storage._write(conn):
                for key, path in removed.items():
                    self._remove_uncataloged_pack(conn, key, path)
        return result

    @staticmethod
    def _remove_uncataloged_pack(conn, key, path):
        if not conn.execute("SELECT 1 FROM packs WHERE pack_key = ?", (key,)).fetchone():
            Path(path).unlink(missing_ok=True)

    @staticmethod
    def _retire_pack(conn, key, cutoff):
        # Keep the footer rebuildable: remove catalog members only with the
        # whole pack, once all have aged past grace and none is a live root.
        if storage.referenced_blobs(conn, pack_key=key) or conn.execute(
            """SELECT 1 FROM blob_locations l JOIN blobs b USING(body_hash) WHERE l.pack_key = ? AND (
                   b.media_json IS NOT NULL OR b.orphaned_at IS NULL OR b.orphaned_at > ?
                   OR EXISTS (SELECT 1 FROM blob_locations other WHERE other.body_hash = b.body_hash
                              AND other.pack_key <> l.pack_key)) LIMIT 1""", (key, cutoff),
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

    def backfill_registration_extractions(self, connection, *, dry_run=True):
        duplicates = """SELECT body_hash FROM blob_registrations
                        GROUP BY body_hash HAVING count(*) > 1"""
        updated = created = 0

        def process(conn, digest):
            nonlocal updated, created
            choices = extractions.selections(conn, digest)
            if not choices:
                return
            now = time.time()
            for document_id, head, locator in extractions.registrations(conn, digest).fetchall():
                changed, new = extractions.sync_registration(
                    conn, document_id, head, locator, choices, now, dry_run=dry_run,
                )
                updated += changed
                created += new

        if dry_run:
            with connection() as conn:
                database = _file_database(conn)
            if database is not None:
                with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as reader:
                    for (digest,) in reader.execute(duplicates).fetchall():
                        process(reader, digest)
        else:
            with connection() as conn:
                digests = conn.execute(duplicates).fetchall()
            for (digest,) in digests:
                with connection() as conn, storage._write(conn):
                    process(conn, digest)
        return {"dry_run": dry_run, "registrations_updated": updated, "versions_created": created}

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
                if "low_confidence_words" in page:
                    _validate_low_confidence_words(page["low_confidence_words"], len(text))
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
            choices = extractions.selections(conn, digest, recipe=(extractor, extractor_version))
            existing_pages = self._page_rows(conn, choices[0].version_id) if choices else ()
            union = {int(heading[5:]): (body_hash, size, metadata)
                     for _, heading, body_hash, size, metadata in existing_pages}
            union.update(incoming)
            entries = sorted(union.items())
            tree = hashlib.sha256()
            tree.update(_json(model).encode())
            for entry in entries:
                tree.update(_json(entry).encode())
            root = tree.hexdigest()
            prior = extractions.binding(conn, doc, digest, root, extractor, extractor_version, locator)
            version = prior[0] if prior else f"ver_{secrets.token_hex(12)}"
            result = _bounded({"document_id": doc, "version_id": version, "created": prior is None,
                               "sections": [{"page_no": number, "ordinal": ordinal, "body_hash": body_hash}
                                            for ordinal, (number, (body_hash, _, _)) in enumerate(entries)]})
            now = time.time()
            selected_at = (
                choices[0].selected_at if choices and choices[0].tree_hash == root and version == head else now
            )
            created_at = now if prior is None else prior[2]
            if prior is None:
                conn.execute(
                    """INSERT INTO doc_versions(version_id, document_id, tree_hash, raw_sha256, extractor,
                           extractor_version, source_locator, created_at, extraction_model, extraction_selected_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (version, doc, root, digest, extractor, extractor_version, locator, created_at, model, selected_at),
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
            choice = extractions.Selection(version, digest, root, extractor, extractor_version,
                                            model, created_at, selected_at)
            extractions.select_version(conn, doc, choice)
            extractions.move_head(conn, doc, head, version, now)
            shared = [choice]
            for sibling, sibling_head, sibling_locator in extractions.registrations(conn, digest).fetchall():
                if sibling != doc:
                    extractions.sync_registration(conn, sibling, sibling_head, sibling_locator, shared, now)
            return result

    def extraction(self, conn, *, extractor, extractor_version, pages=None, blob_id=None, document_id=None,
                   version_id=None, include_review_corrections=True, allow_private=True):
        _str(extractor, "extractor", 128)
        _str(extractor_version, "extractor_version", 128)
        doc, digest, _, locator, count = self._target(conn, blob_id, document_id, version_id)
        hidden = not allow_private and _lookup(conn, _blob_id(digest))[3] == "private"
        wanted = None
        if pages is not None:
            if not isinstance(pages, list) or not pages:
                raise DocumentInvalid("pages must be a nonempty array of page numbers")
            wanted = {_int(page, "page_no", 1, count) for page in pages}
        choices = extractions.selections(conn, digest, recipe=(extractor, extractor_version))
        if not choices:
            raise DocumentNotFound("extraction not found")
        selected = choices[0]
        local = extractions.binding(conn, doc, digest, selected.tree_hash, extractor, extractor_version, locator)
        if local is None:
            raise DocumentNotFound("selected extraction is not bound to this registration; run the registration backfill")
        version, _, created_at = local
        records, sections = [], []
        remaining = RESPONSE_LIMIT
        for ordinal, heading, digest, size, metadata in self._page_rows(conn, version):
            number = int(heading[5:])
            if wanted is not None and number not in wanted:
                continue
            if hidden:
                item = {"page_no": number, "text": None, **PRIVATE}
            else:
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
        if include_review_corrections and (flagged := {item["page_no"] for item in records if item.get("needs_review")}):
            # Keep OCR text and word offsets intact. Corrections apply only to
            # the exact OCR page judged.
            from store.review.ocr import corrections

            applied = corrections(conn, version, flagged)
            for item in records:
                if item["page_no"] in applied:
                    item["review_correction"] = applied[item["page_no"]]
        return _bounded({"document_id": doc, "version_id": version, "created": False, "created_at": created_at,
                         "model": None if hidden else selected.model, "sections": sections, "pages": records,
                         **(PRIVATE if hidden else {})})
