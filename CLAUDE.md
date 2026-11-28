# khonliang-store

Bus-native agent and sole authority for artifact storage. Store owns the
SQLite database for raw artifacts and indexed documents and hosts a browser
viewer. Configure the database file with `artifacts.db_path`; the default
is `store_artifacts.db` next to the config.

## Skills

- `artifact_create` persists content and metadata. `artifact_import`
  verifies byte-complete operator imports while preserving IDs.
- `artifact_list`, `artifact_metadata`, `artifact_get`, `artifact_head`,
  `artifact_tail`, `artifact_grep`, and `artifact_excerpt` read from SQLite.
  The latter two also support indexed document retrieval.
- `display(artifacts, layout='tabs')` prefetches from the same database
  in-process and returns a browser URL. Renderers are extensible via
  `@register_renderer("type/x")`.

## Stack

- Python, async throughout
- SQLite-backed artifact storage and indexing (`LocalArtifactStore`)
- Native khonliang-bus agent via `khonliang-bus-lib`

## Ecosystem position

```
INFRASTRUCTURE (services)
├─ khonliang-scheduler  — LLM inference scheduling
└─ khonliang-bus        — agent bus service, service registry,
                          and MCP adapter

LIBRARIES (Python)
├─ khonliang            — agent primitives, stores, MCP transport
├─ khonliang-bus-lib    — agent base/client for bus registration
└─ researcher-lib       — evaluation primitives

AGENTS/APPS
├─ researcher  — ingest world: papers, OSS, RSS → corpus
├─ developer   — dev lifecycle: FRs, specs, work units, git/PRs
├─ reviewer    — code review across models and vendors
└─ store       — artifact backend + viewer  ← THIS REPO
```

## Architecture boundary

- **khonliang-bus-lib** = library. Agent primitives. Don't reimplement.
- **khonliang-bus** = service. Store registers with it via bus-lib.
  Store does **not** run the bus itself.
- **khonliang-developer / khonliang-reviewer / khonliang-researcher**
  = sibling agents. No direct imports across these repos — any
  cross-agent interaction goes through the bus like every other
  agent-to-agent call.

When in doubt: if it's about *storing, reading, rendering, or
displaying an artifact*, it belongs here. The artifact lifecycle
(read, write, render, display) lives in this repo today.

## Running

Preferred bus-native agent:

```bash
.venv/bin/python -m store.agent --id store-primary --bus http://localhost:8788 --config /abs/path/config.yaml
```

For dogfooding, start and restart store through khonliang-bus
lifecycle tools when the bus is running. Config paths must be
absolute for cross-session launches.

## MCP tool response convention

Same as researcher / developer / reviewer: token-efficient, no
preamble, data-only, default to brief.

## Claude's role

Pure code + code review. When this repo grows real functionality,
each addition goes through a PR with Copilot review; Claude-authored
commits get a cross-vendor review before merge (per the user-level
convention in `~/.claude/CLAUDE.md`).
