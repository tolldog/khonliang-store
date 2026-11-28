"""Range-serving placement contract. Local disk is the only v1 backend."""

import os
from dataclasses import dataclass
from typing import Protocol

from . import PackIntegrityError, TierUnavailable


@dataclass(frozen=True, slots=True)
class Pack:
    key: str
    path_or_uri: str
    size: int
    footer_offset: int


class Tier(Protocol):
    def read_range(self, pack: Pack, offset: int, length: int) -> bytes:
        """Read exactly the requested span, or raise a typed placement failure."""
        ...


class RemoteTier(Tier, Protocol):
    """Future URI adapter; must enforce exact range status and Content-Range."""


class LocalTier:
    def read_range(self, pack: Pack, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0 or offset + length > pack.size:
            raise PackIntegrityError(f"invalid range in pack {pack.key}")
        try:
            fd = os.open(pack.path_or_uri, os.O_RDONLY)
            try:
                data = os.pread(fd, length, offset)
            finally:
                os.close(fd)
        except OSError as exc:
            raise TierUnavailable(f"cannot read local pack {pack.key}") from exc
        if len(data) != length:
            raise PackIntegrityError(f"short read in pack {pack.key}")
        return data


LOCAL_TIER = LocalTier()
