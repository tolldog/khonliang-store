# khonliang-store

Bus-native agent that owns artifact storage in SQLite and serves a
browser-based viewer for rendered artifacts.

## Artifact skills

- **Read API** — `artifact_list`, `artifact_metadata`, `artifact_get`,
  `artifact_head`, `artifact_tail`, `artifact_grep`, and `artifact_excerpt`.
- **Write API** — `artifact_create(kind, title, content, ...)` persists a new artifact.
- **Operator import** — `artifact_import(rows, dry_run, ...)` verifies and
  imports byte-complete artifacts while preserving IDs and metadata.
  Requires operator authorization; dry runs audit without writing artifacts.
- **`display(artifacts, layout='tabs')`** — opens a browser viewer after
  prefetched reads from SQLite. The renderer registry is extensible via
  `@register_renderer("type/x")`.

Set `artifacts.db_path` to select the SQLite file. Relative paths resolve
next to the config file; the default is `store_artifacts.db`.

## Indexed documents

With the document codec installed,
`artifact_create(document={project, owner, title, media_type, ...})` also
indexes Markdown or plain text. The response includes the raw artifact ID
and a logical document ID and pinned version ID.

Use `artifact_grep(mode="indexed", query=..., project=...)` for ranked
section handles and unverified previews. Use `artifact_excerpt` with
`mode="outline"` for a manifest, `mode="section"` for one body, or
`mode="cite"` with a pinned `version_id` and quote anchor for verified
evidence. A `cursor` continues the same version even if its head advances.
The `budget_chars` cap counts the complete serialized indexed response.
Raw artifact reads are unchanged.

These skills scope results to one project, explicitly supplied or inferred
from a document/version ID. The bus does not provide verified caller
identity. Project scoping prevents accidental cross-project results, not
access by a malicious caller; the trust boundary is the loopback-bound bus
(audit FAB-01).

## User-side CLIs

- **`kh-stage`** — captures byte-shaped agent inputs (currently
  `git diff --cached` via `--diff`; `--changed-files`, `--module`,
  `--repo`, `--with-context` are reserved depth flags wired today
  but not yet implemented) and writes a bundle to
  `/var/lib/khonliang/staging/<uuid>/`. Prints a routable handle
  `fs:<uuid>` on stdout. Reviewer (and other agents) resolve the
  handle on their side, so the bytes never travel through the
  caller's MCP context.
  Tracked under `fr_khonliang-bus-lib_520ce3bf` (retargeted to
  this repo) and `fr_reviewer_800e851d` (matching consumer).

  Install steps (one-time, run as root):
  ```bash
  # 1. Create the staging dir with setgid bit so bundles inherit the group
  install -d -o root -g khonliang -m 2770 /var/lib/khonliang/staging

  # 2. Drop a tmpfiles.d snippet so stale bundles cleanup after 1 day
  cat >/etc/tmpfiles.d/khonliang-staging.conf <<'EOF'
  d /var/lib/khonliang/staging 2770 root khonliang 1d
  EOF
  systemd-tmpfiles --create /etc/tmpfiles.d/khonliang-staging.conf

  # 3. Add the human user to the khonliang group (then re-login)
  usermod -aG khonliang <username>
  ```

  Override the staging root via `KHONLIANG_STAGING_ROOT` env var
  (useful for tests and dev). Service users that read the bundles
  (reviewer etc.) must be in the `khonliang` group.

  Usage:
  ```bash
  # Stage the staged diff of the current working tree
  HANDLE=$(kh-stage --diff)         # prints "fs:8f3a2e1c-..."
  echo "$HANDLE"

  # Pass to reviewer (once fr_reviewer_800e851d lands)
  reviewer.review_diff staging_handle="$HANDLE"
  ```

## Architecture boundary

- **khonliang-bus-lib** — agent SDK. `BaseAgent` + `@handler` +
  `AgentTestHarness` come from here.
- **khonliang-bus** — the bus service. Store registers as a
  participant; it does not run the bus itself.
- **khonliang-developer** / **khonliang-reviewer** — sibling agents.
  They consume artifacts through Store's bus skills.

Store intentionally has **no** dependencies on khonliang-developer or
khonliang-reviewer. If a cross-agent interaction is needed, it goes
through the bus like every other agent-to-agent call.

## Running

```bash
# Install into the bus
python -m store.agent install --id store-primary --bus http://localhost:8788 --config config.yaml

# Start (normally done by the bus on boot)
python -m store.agent --id store-primary --bus http://localhost:8788 --config config.yaml

# Uninstall
python -m store.agent uninstall --id store-primary --bus http://localhost:8788 --config config.yaml
```

Copy `config.example.yaml` to `config.yaml` and edit for your local
bus URL. The config file is git-ignored.

## Development

```bash
pip install -e ".[test]"
pytest -q
python -m compileall store
```

Per the khonliang convention:
- Each change goes through a PR with Copilot review.
- Local `config.yaml` + `data/` + `logs/` are git-ignored.
- Commit messages reference the FR id where applicable.
