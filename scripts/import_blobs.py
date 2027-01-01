#!/usr/bin/env python3
"""Register local PDFs and images with store-primary through the bus."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import httpx

_REQUEST_URL = "http://localhost:8788/v1/request"
_TIMEOUT = 120
_KINDS = {"scan", "pdf", "map", "photo", "render"}
_KIND_BY_SUFFIX = {
    ".pdf": "pdf",
    ".tif": "scan",
    ".tiff": "scan",
    ".bmp": "photo",
    ".gif": "photo",
    ".ico": "photo",
    ".jpeg": "photo",
    ".jpg": "photo",
    ".png": "photo",
    ".webp": "photo",
}


def _walk(directory: Path):
    def on_error(exc: OSError) -> None:
        raise exc

    for root, dirs, files in os.walk(directory, onerror=on_error):
        dirs[:] = sorted(name for name in dirs if not name.startswith("."))
        for name in sorted(files):
            path = Path(root) / name
            if not name.startswith(".") and path.suffix.lower() in _KIND_BY_SUFFIX:
                if path.is_file():
                    yield {"path": str(path)}


def _args(row: dict, base: Path, opts: argparse.Namespace) -> dict:
    if not isinstance(row, dict) or not isinstance(row.get("path"), str) or not row["path"]:
        raise ValueError("expected an object with a nonempty path")
    path = (base / Path(row["path"]).expanduser()).resolve(strict=True)
    if not path.is_file():
        raise ValueError("path is not a regular file")
    project = row.get("project", opts.project)
    title = row.get("title", path.stem)
    kind = row.get("kind", _KIND_BY_SUFFIX.get(path.suffix.lower()))
    sensitivity = row.get("sensitivity", "private")
    if not isinstance(project, str) or not project.strip():
        raise ValueError("project is required (entry project or --project)")
    if not isinstance(title, str) or not title.strip():
        raise ValueError("title must be a nonempty string")
    if not isinstance(kind, str) or kind not in _KINDS:
        raise ValueError("kind must be scan, pdf, map, photo, or render")
    if sensitivity not in ("public", "private"):
        raise ValueError("sensitivity must be public or private")
    args = {"path": str(path), "project": project, "owner": opts.owner,
            "title": title, "kind": kind, "sensitivity": sensitivity}
    for key in ("source", "metadata"):
        if key in row:
            if not isinstance(row[key], dict):
                raise ValueError(f"{key} must be an object")
            args[key] = row[key]
    return args


def _put(client: httpx.Client, args: dict) -> dict:
    response = client.post(_REQUEST_URL, json={"agent_id": "store-primary",
                           "operation": "blob_put", "args": args, "timeout": _TIMEOUT})
    response.raise_for_status()
    body = response.json()
    if not isinstance(body, dict):
        raise ValueError("invalid bus response")
    for envelope in (body, body.get("result")):
        if isinstance(envelope, dict) and (error := envelope.get("error")):
            if isinstance(error, dict):
                raise ValueError(f"{error.get('code', 'error')}: {error.get('message', '')}")
            raise ValueError(str(error))
    result = body.get("result")
    if (not isinstance(result, dict) or not isinstance(result.get("bytes_stored"), bool)
            or not isinstance(result.get("registration_created"), bool)
            or not isinstance(result.get("near_duplicates"), list)):
        raise ValueError("invalid blob_put response")
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="*", help="directories to walk recursively")
    parser.add_argument("--manifest", type=Path, help="JSON manifest instead of directories")
    parser.add_argument("--project", help="project for entries without a project")
    parser.add_argument("--owner", required=True, help="owner for all registrations")
    parser.add_argument("--dry-run", action="store_true", help="show registrations without contacting the bus")
    opts = parser.parse_args(argv)
    if bool(opts.directories) == bool(opts.manifest):
        parser.error("provide directories or --manifest, not both")
    if opts.directories and not opts.project:
        parser.error("--project is required with directories")

    counts = dict(stored=0, reregistered=0, existing=0, near_duplicates=0, errors=0, planned=0)

    def error(label, exc):
        counts["errors"] += 1
        print(f"{label}: {exc}", file=sys.stderr)

    with httpx.Client(timeout=_TIMEOUT + 5, trust_env=False) as client:
        def process(row, base, label):
            try:
                args = _args(row, base, opts)
                if opts.dry_run:
                    print(f"would register {args['path']} ({args['project']}, {args['kind']}, {args['sensitivity']})")
                    counts["planned"] += 1
                    return
                result = _put(client, args)
                if result["bytes_stored"]:
                    counts["stored"] += 1
                elif result["registration_created"]:
                    counts["reregistered"] += 1
                else:
                    counts["existing"] += 1
                counts["near_duplicates"] += len(result["near_duplicates"])
            except (OSError, RuntimeError, ValueError, httpx.HTTPError) as exc:
                error(label, exc)

        if opts.manifest:
            try:
                manifest = opts.manifest.expanduser().resolve(strict=True)
                rows = json.loads(manifest.read_text(encoding="utf-8"))
                if not isinstance(rows, list):
                    raise ValueError("manifest must be a JSON array")
            except (OSError, RuntimeError, ValueError) as exc:
                error(opts.manifest, exc)
            else:
                for index, row in enumerate(rows, start=1):
                    process(row, manifest.parent, f"manifest entry {index}")
        else:
            for directory in opts.directories:
                try:
                    for row in _walk(directory.expanduser()):
                        process(row, Path.cwd(), row["path"])
                except OSError as exc:
                    error(directory, exc)

    print(f"stored: {counts['stored']}; re-registered (same bytes): {counts['reregistered']}; "
          f"already registered: {counts['existing']}; near-duplicates reported: {counts['near_duplicates']}; "
          f"errors: {counts['errors']}")
    if opts.dry_run:
        print(f"dry-run: {counts['planned']} planned")
    return 1 if counts["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
