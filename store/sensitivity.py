"""Read-time sensitivity for artifacts and documents sharing Store sources."""
from store.schema import artifact_source_blob_sql

PRIVATE = {"sensitivity": "private", "redacted": "private"}
_SOURCE_BLOB = artifact_source_blob_sql("a.metadata")


class Sensitivity:
    """Resolve source links on the same connection as the read.

    UNION deduplicates graph nodes, including cycles in artifact source IDs.
    Blob policy is shared across registrations of the same bytes. Retired
    registrations and blob policies still protect surviving derived text.
    """

    def __init__(self, conn):
        self.conn = conn
        self._cache = {}

    def private(self, *, artifact_id=None, document_id=None, version_id=None, blob_id=None):
        for kind, value in (("artifact", artifact_id), ("document", document_id),
                            ("version", version_id), ("blob", blob_id)):
            if isinstance(value, str):
                key = (kind, value)
                if key not in self._cache:
                    self._cache[key] = self._resolve(kind, value)
                if self._cache[key]:
                    return True
        return False

    def public_blob(self, blob_id):
        if not isinstance(blob_id, str) or not blob_id.startswith("blob_"):
            return False
        digest_prefix = blob_id[5:]
        return self.conn.execute(
            """SELECT 1 FROM blobs WHERE media_json IS NOT NULL AND sensitivity = 'public'
                   AND substr(body_hash, 1, 24) = ?
               UNION ALL
               SELECT 1 FROM retired_blob_sensitivity WHERE sensitivity = 'public'
                   AND substr(body_hash, 1, 24) = ?
               LIMIT 1""",
            (digest_prefix, digest_prefix),
        ).fetchone() is not None

    def _resolve(self, kind, identifier):
        return self.conn.execute(
            f"SELECT 1 WHERE {private_source_sql('?', '?')}", (kind, identifier),
        ).fetchone() is not None


def private_source_sql(kind_sql, id_sql):
    """SQL predicate for sensitivity-aware filtering before ranking and pagination.

    Both expressions are trusted query fragments, never request parameters.
    """
    return f"""EXISTS (
            WITH RECURSIVE sources(kind, id) AS (
                VALUES ({kind_sql}, {id_sql})
                UNION
                SELECT 'artifact', j.value FROM sources s JOIN artifacts a ON s.kind = 'artifact' AND a.id = s.id
                JOIN json_each(CASE WHEN json_valid(a.source_artifacts) THEN a.source_artifacts END) j
                WHERE j.type = 'text'
                UNION
                SELECT 'version', x.version_id FROM sources s JOIN doc_version_sources x
                    ON s.kind = 'artifact' AND x.raw_artifact_id = s.id
                UNION
                SELECT 'version', json_extract(a.metadata, '$.version_id') FROM sources s JOIN artifacts a
                    ON s.kind = 'artifact' AND a.id = s.id
                WHERE json_valid(a.metadata) AND json_type(a.metadata, '$.version_id') = 'text'
                UNION
                SELECT 'document', json_extract(a.metadata, '$.document_id') FROM sources s JOIN artifacts a
                    ON s.kind = 'artifact' AND a.id = s.id
                WHERE json_valid(a.metadata) AND json_type(a.metadata, '$.document_id') = 'text'
                UNION
                SELECT 'blob', ({_SOURCE_BLOB}) FROM sources s JOIN artifacts a ON s.kind = 'artifact' AND a.id = s.id
                WHERE ({_SOURCE_BLOB}) IS NOT NULL
                UNION
                SELECT 'document', v.document_id FROM sources s JOIN doc_versions v
                    ON s.kind = 'version' AND v.version_id = s.id
                UNION
                SELECT 'artifact', x.raw_artifact_id FROM sources s JOIN doc_version_sources x
                    ON s.kind = 'version' AND x.version_id = s.id
                UNION
                SELECT 'artifact', v.raw_artifact_id FROM sources s JOIN doc_versions v
                    ON s.kind = 'version' AND v.version_id = s.id AND v.raw_artifact_id IS NOT NULL
                UNION
                SELECT 'body', d.body_hash FROM sources s JOIN blob_document_provenance d
                    ON s.kind = 'document' AND d.document_id = s.id
            )
            SELECT 1 FROM sources s WHERE
                (s.kind = 'blob' AND EXISTS (
                    SELECT 1 FROM blobs b WHERE b.media_json IS NOT NULL AND b.sensitivity = 'private'
                        AND substr(b.body_hash, 1, 24) = substr(s.id, 6) AND substr(s.id, 1, 5) = 'blob_'
                    UNION ALL
                    SELECT 1 FROM retired_blob_sensitivity r WHERE r.sensitivity = 'private'
                        AND substr(r.body_hash, 1, 24) = substr(s.id, 6) AND substr(s.id, 1, 5) = 'blob_'
                )) OR (s.kind = 'body' AND EXISTS (
                    SELECT 1 FROM blobs b WHERE b.body_hash = s.id AND b.sensitivity = 'private'
                    UNION ALL
                    SELECT 1 FROM retired_blob_sensitivity r WHERE r.body_hash = s.id AND r.sensitivity = 'private'
                )) OR (s.kind = 'artifact' AND EXISTS (
                    SELECT 1 FROM artifacts a WHERE a.id = s.id AND json_valid(a.metadata)
                        AND json_extract(a.metadata, '$.sensitivity') = 'private' AND NOT EXISTS (
                            SELECT 1 FROM blobs b WHERE b.media_json IS NOT NULL AND b.sensitivity = 'public'
                                AND substr(b.body_hash, 1, 24) = substr(({_SOURCE_BLOB}), 6)
                            UNION ALL
                            SELECT 1 FROM retired_blob_sensitivity r WHERE r.sensitivity = 'public'
                                AND substr(r.body_hash, 1, 24) = substr(({_SOURCE_BLOB}), 6)
                        )
                )) LIMIT 1
            )"""


def artifact_is_private(artifact, policy=None):
    metadata = artifact.get("metadata") or {}
    if not isinstance(metadata, dict):
        metadata = {}
    source_blob = metadata.get("source_blob")
    document_id, version_id = metadata.get("document_id"), metadata.get("version_id")
    sources = artifact.get("source_artifacts") or metadata.get("source_artifacts")
    if policy is None:
        # The bus-only backend has no Store catalog to resolve inherited privacy.
        return bool(metadata.get("sensitivity") == "private" or source_blob or document_id or version_id or sources)
    if policy.private(artifact_id=artifact.get("id"), blob_id=source_blob, document_id=document_id, version_id=version_id):
        return True
    if isinstance(sources, list) and any(policy.private(artifact_id=source) for source in sources):
        return True
    return metadata.get("sensitivity") == "private" and not policy.public_blob(source_blob)


def private_view(item, *, keep=(), hide=()):
    """Keep only structural fields, replacing designated private fields with null."""
    return {**{key: item[key] for key in keep if key in item}, **dict.fromkeys(hide), **PRIVATE}


def private_artifact(item):
    return private_view(item, keep=("id", "kind"), hide=("title", "metadata", "extra"))
