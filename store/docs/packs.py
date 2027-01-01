"""V1 pack: concatenated bodies, a versioned JSON index, then its uint64-BE length."""

import hashlib
import json
import os
import re
import struct
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from . import DocumentInvalid, PackIntegrityError, TierUnavailable
from .placement import Pack

_FOOTER_LIMIT = 16 * 1024 * 1024
_TRAILER = struct.Struct(">Q")
_DIGEST = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True, slots=True)
class PackEntry:
    body_hash: str
    offset: int
    length: int


def pack_path(data_dir: str | Path, key: str) -> Path:
    if not _DIGEST.fullmatch(key):
        raise PackIntegrityError("invalid pack key")
    return Path(data_dir).resolve() / "doc-packs" / f"{key}.pack"


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _footer(entries: list[PackEntry]) -> bytes:
    wire = [{"body_hash": entry.body_hash, "offset": entry.offset, "length": entry.length} for entry in entries]
    footer = json.dumps({"version": 1, "entries": wire}, separators=(",", ":")).encode("ascii")
    if len(footer) > _FOOTER_LIMIT:
        raise DocumentInvalid("document pack index exceeds the v1 footer limit")
    return footer


def prepare_file_pack(data_dir: Path, source: Path, digest, size: int) -> tuple[Pack, list[PackEntry]]:
    """Install a single-member pack from a private staging file, without recopying its body.

    The source is consumed as a raw file, but remains a hard link to the pack
    until the catalog caller leaves its staging directory. It can restore the
    link if a concurrent GC unlinks the canonical name before publication.
    """
    entries = [PackEntry(digest.hexdigest(), 0, size)]
    footer = _footer(entries)
    tail = footer + _TRAILER.pack(len(footer))
    digest = digest.copy()
    digest.update(tail)
    key = digest.hexdigest()
    path = pack_path(data_dir, key)
    pack = Pack(key, str(path), size + len(tail), size)
    pending = source.with_name("pack-link")
    try:
        path.parent.mkdir(exist_ok=True)
        _sync_directory(path.parent.parent)
        with source.open("ab") as file:
            if file.tell() != size:
                raise PackIntegrityError("staged binary body changed before pack preparation")
            file.write(tail)
            file.flush()
            os.fchmod(file.fileno(), 0o600)
            os.fsync(file.fileno())
        os.link(source, pending)
        os.replace(pending, path)
        _sync_directory(path.parent)
    except OSError as exc:
        raise TierUnavailable("cannot prepare local binary pack") from exc
    return pack, entries


def restore_file_pack(pack: Pack, staged: Path) -> None:
    """Restore a prepared pack unlinked by GC before its catalog transaction."""
    try:
        os.link(staged, pack.path_or_uri)
        _sync_directory(Path(pack.path_or_uri).parent)
    except FileExistsError:
        pass
    except OSError as exc:
        raise TierUnavailable("cannot restore prepared binary pack") from exc


def write_pack(data_dir: Path, bodies: Mapping[str, bytes | Path]) -> tuple[Pack, list[PackEntry]]:
    """Durably install a nonempty set of members; publish SQLite rows afterwards."""
    if not bodies:
        raise DocumentInvalid("cannot create a pack without members")
    directory = data_dir.resolve() / "doc-packs"
    tmp_path = None
    try:
        directory.mkdir(exist_ok=True)
        # Also sync the parent when reusing a directory left by a failed writer.
        _sync_directory(directory.parent)
        digest = hashlib.sha256()
        entries = []
        offset = 0
        with tempfile.NamedTemporaryFile(dir=directory, prefix=".writing-", delete=False) as tmp:
            tmp_path = tmp.name
            for body_hash, data in bodies.items():
                if isinstance(data, Path):
                    body_digest = hashlib.sha256()
                    length = 0
                    with data.open("rb") as source:
                        while chunk := source.read(1024 * 1024):
                            tmp.write(chunk)
                            digest.update(chunk)
                            body_digest.update(chunk)
                            length += len(chunk)
                    if body_digest.hexdigest() != body_hash:
                        raise PackIntegrityError(f"SHA-256 mismatch for body {body_hash}")
                else:
                    length = len(data)
                    tmp.write(data)
                    digest.update(data)
                entries.append(PackEntry(body_hash, offset, length))
                offset += length
            footer = _footer(entries)
            trailer = _TRAILER.pack(len(footer))
            for data in (footer, trailer):
                tmp.write(data)
                digest.update(data)
            tmp.flush()
            os.fsync(tmp.fileno())
        key = digest.hexdigest()
        path = pack_path(data_dir, key)
        pack = Pack(key, str(path), offset + len(footer) + len(trailer), offset)
        if path.exists():
            # A previous SQL rollback or crash may have left this exact pack.
            read_footer(pack)
        else:
            os.replace(tmp_path, path)
            tmp_path = None
        _sync_directory(directory)
        return pack, entries
    except OSError as exc:
        raise TierUnavailable("cannot install local document pack") from exc
    finally:
        if tmp_path is not None:
            Path(tmp_path).unlink(missing_ok=True)


def read_footer(pack: Pack) -> list[PackEntry]:
    """Read and validate a committed pack's directory against its trusted key."""
    start = pack.footer_offset
    footer_length = pack.size - start - _TRAILER.size
    if not 0 <= start or not 0 < footer_length <= _FOOTER_LIMIT:
        raise PackIntegrityError(f"invalid footer bounds for pack {pack.key}")
    try:
        with open(pack.path_or_uri, "rb") as file:
            if os.fstat(file.fileno()).st_size != pack.size:
                raise PackIntegrityError(f"wrong size for pack {pack.key}")
            file.seek(start)
            tail = file.read(footer_length + _TRAILER.size)
            if len(tail) != footer_length + _TRAILER.size or _TRAILER.unpack_from(tail, footer_length)[0] != footer_length:
                raise PackIntegrityError(f"invalid trailer for pack {pack.key}")
            file.seek(0)
            if hashlib.file_digest(file, "sha256").hexdigest() != pack.key:
                raise PackIntegrityError(f"SHA-256 mismatch for pack {pack.key}")
    except OSError as exc:
        raise TierUnavailable(f"cannot read local pack {pack.key}") from exc

    try:
        index = json.loads(tail[:footer_length])
        if not isinstance(index, dict) or type(index.get("version")) is not int or index["version"] != 1:
            raise ValueError("unsupported footer version")
        wire_entries = index.get("entries")
        if not isinstance(wire_entries, list) or not wire_entries:
            raise ValueError("missing footer entries")
        entries = []
        seen = set()
        next_offset = 0
        for item in wire_entries:
            if not isinstance(item, dict):
                raise ValueError("invalid footer entry")
            key, offset, length = item.get("body_hash"), item.get("offset"), item.get("length")
            if not isinstance(key, str) or not _DIGEST.fullmatch(key) or key in seen:
                raise ValueError("invalid or repeated body hash")
            if type(offset) is not int or type(length) is not int or offset != next_offset or length < 0:
                raise ValueError("invalid body range")
            next_offset += length
            if next_offset > start:
                raise ValueError("body overlaps footer")
            entries.append(PackEntry(key, offset, length))
            seen.add(key)
        if next_offset != start:
            raise ValueError("unindexed bytes before footer")
        return entries
    except (ValueError, RecursionError) as exc:
        raise PackIntegrityError(f"invalid footer for pack {pack.key}") from exc
