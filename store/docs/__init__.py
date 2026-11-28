"""Store-owned document manifests and immutable section bodies."""


class DocumentError(Exception):
    """A document storage failure with a stable skill-facing code."""

    code: str


class DocumentNotFound(DocumentError):
    code = "not_found"


class DocumentConflict(DocumentError):
    code = "conflict"


class DocumentInvalid(DocumentError):
    code = "invalid"


class DocumentUnavailable(DocumentError):
    code = "unavailable"


class PackIntegrityError(DocumentError):
    code = "integrity"


class TierUnavailable(DocumentError):
    code = "tier_unavailable"
