# khonliang-store

Bus-native store agent. Target eventual owner of the artifact backend
(currently served by the bus's `bus_artifact_*` MCP surface) and host
of a browser-based viewer mode for rendered artifacts.

## Status — Phase 4b composite + migration landed; bus deprecation follows

Registered bus agent. Skill surface today:

- **Read API** — `artifact_list`, `artifact_metadata`,
  `artifact_get`, `artifact_head`, `artifact_tail`,
  `artifact_grep`, `artifact_excerpt`. All seven route through
  an `ArtifactBackend` abstraction.
- **Write API** — `artifact_create(kind, title, content, ...)`
  — persists a new artifact via the configured backend.
- **Migration** — `artifact_migrate_from_bus(limit, dry_run)`
  reads the bus's REST list and copies each artifact into the
  local SQLite store, preserving ids. Idempotent; successful
  calls return `{copied, skipped, errors, scanned, dry_run}`.
  Failure responses may also carry an `error` key — for
  example, when the configured backend doesn't support
  migration, when `dry_run` or `limit` arguments are
  malformed, or when the bus list request itself fails. The
  bus's list endpoint has no cursor today, so the skill
  processes at most `limit` artifacts (capped at 100) per
  call.
- **`display(artifacts, layout='tabs')`** — lazy in-process HTTP
  viewer that pre-fetches via the same `ArtifactBackend` and
  returns a browser URL. Renderer registry extensible via
  `@register_renderer("type/x")`.

Backends are config-driven via `[artifacts] backend: bus |
local | composite` (see `config.example.yaml`). The default
`bus` keeps the Phase-2 read-only proxy behavior; `local`
switches to the SQLite write path with no bus fallback;
`composite` (Phase 4b, recommended for migrating deployments)
writes locally and reads check local-first with bus fallback.

Tracked under `fr_store_ef668d56` (composite + migration),
`fr_store_73e5a6f4` (writes), `fr_store_08c1c6b2` (reads),
`fr_store_d22556bb` (viewer). Phase-1 scaffold under
`fr_store_4ea7d48b` is complete.

## Indexed documents

With the local Store backend and the document codec installed,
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

## Blobs

The store registers local scans, PDFs, maps, photos, and renders as blobs.
Run the importer on the store host, with files under one of the store's
configured `blobs.allowed_roots`. It sends file paths to `store-primary`
through the local bus; it does not upload the file contents. Use `--dry-run`
to preview the registrations without contacting the bus.

```bash
python scripts/import_blobs.py --project archives --owner archivist --dry-run /srv/scans
python scripts/import_blobs.py --project archives --owner archivist /srv/scans
python scripts/import_blobs.py --owner archivist --manifest manifest.json
```

The manifest is a JSON array of entries such as:

```json
[
  {
    "path": "scans/map.tif",
    "title": "Township map",
    "kind": "map",
    "project": "archives",
    "sensitivity": "private",
    "source": {"repository": "Town archive", "citation": "Box 2"},
    "metadata": {"year": 1900}
  }
]
```

Relative manifest paths are resolved from the manifest's directory. An entry's
project overrides `--project`; `--owner` applies to every entry. The title
defaults to the file stem and kind defaults to `pdf` for PDFs, `scan` for
TIFFs, and `photo` for other supported image extensions. Sensitivity defaults
to `private`. The summary distinguishes new bytes from new registrations
of existing bytes and counts near-duplicate matches and errors. An import
exits nonzero if any entries fail.

Private blob text, titles, citations, and derived text are visible only to
on-host agents and the local operator. Other callers receive null text fields
and `redacted: "private"`; private file locations and thumbnails are denied.
Private artifacts are redacted before raw grep runs. Content-filtered
searches omit private matches completely for untrusted callers: this includes
indexed text searches, blob and artifact metadata filters, distill field/value
and range searches, and query-based distill batches. Unfiltered listings can
still include private IDs with redaction markers.
The loopback viewer can still show private content. Shared bytes and their
extractions inherit the most restrictive registration's sensitivity.
Use `blob_set_sensitivity(blob_id, sensitivity, reason, project?)` from a
trusted origin to change every registration, or just those in one project.
The Store records each change with its actor, origin, time and reason.
Media decoding also has a per-image or rendered PDF page pixel limit
(default: 50 million), tunable with `KHONLIANG_BLOB_MAX_PIXELS` on the store.

### Binary media and OCR skills

With the `local` or `composite` backend, `blob_put` registers an image or PDF
from exactly one configured filesystem path, enabled public HTTP(S) URL, or
inline base64 input (up to 1 MiB decoded). Bytes are shared by SHA-256; a
registration is a document in the caller's project and owner scope. Its initial
`raw` version has no text sections. Near-duplicate pages are reported, never
merged. If the duplicate lookup fails after registration, `blob_put` still
succeeds and returns a `near_duplicates_error` note. Configure the allowed
roots, URL fetch, and size limits under `blobs`.

Use `blob_metadata` for provenance and extraction summaries, `blob_locate`
for a verified read-only cache path and loopback viewer URL, and
`blob_thumbnail` for a bounded JPEG. A private registration keeps the shared
blob private until collection; private responses are served only to loopback
viewer clients. `blob_search` lists registrations by metadata or searches
current OCR sections and returns one hit per raw blob and page. A project filter
selects a registration in that project. Without it, each hit reports the
earliest matching registration and the total `registrations` count.

Search also includes indexed documents whose source artifact has a
`metadata.source_blob` pointing to the blob. A derived result carries the
derived document and version IDs, its artifact kind (`derived_kind`), and an
optional `metadata.page`. Search filters still apply to the source blob's
registration, not the derived document. Each matching derived document
appears once per source blob and is listed under `blob_metadata.derived` with
its project, head version ID, and the newest linked artifact ID for that head
and source blob. Derived documents do not move the source registration's OCR
head.

For either `blob_search(query=...)` or `artifact_grep(mode="indexed", ...)`,
set `fuzzy=true` to search across common OCR misreadings. For example,
`query="Philip Hoy"` can find a section containing `Rev. Philip Hay`. Fuzzy
queries accept up to 16 distinct plain-text words, not FTS5 operators.
Words of at least three characters use up to 64 alternatives, each making
one replacement from this table:

| Interchangeable characters or sequences |
| --- |
| `a`, `o`, `e`, `u`, `i` |
| `rn`, `m` |
| `cl`, `d` |
| `li` or `il` ↔ `h` |
| `u`, `n` |
| `c`, `e` |
| `1`, `l`, `I` |
| `0`, `O` |
| `5`, `S` |
| `8`, `B` |

A hit matching more query words in the same section ranks higher. Among hits
with equal coverage, more exact spellings rank higher. Fuzzy hits include
`matched_terms` (spellings found in the text) and `match` (`exact` if the
matched words needed no substitutions, otherwise `ocr_variant`). The default
`fuzzy=false` retains ordinary FTS5 syntax and results.

`doc_publish_extraction` publishes literal text in one `Page N` section per
page. Later batches for the same raw bytes and extractor version extend or
replace pages. `doc_extraction_get` returns the latest matching extraction or
its requested available pages. Both skills can take a `version_id` to verify
they target the intended raw bytes. Extractions are shared across the blob's
registrations, but each registration has its own version IDs and pinned page
citations (`artifact_excerpt(mode="cite")`). New registrations inherit the
selected version for each OCR recipe. OCR pages may also carry
`low_confidence_words`: up to 50 entries with text, probability from 0 to 1,
character offsets, and up to five alternative spellings per word.

For registrations that predate shared OCR, call `store_maintenance` with
`action="backfill_registration_extractions"`. The default dry run counts
affected registrations and missing versions; pass `dry_run=false` to apply it.
Backfill uses the latest selected extraction per raw blob and OCR recipe and
preserves existing pinned versions.

`blob_link` adds a registration for existing bytes. `blob_unlink` refuses held
registrations; after the last unlink, `blob_gc` reports or collects blobs past
the grace period (dry run by default). Unreferenced OCR text follows the same
grace period and appears separately as `section_candidates` and
`section_deleted`. Collection never rewrites an immutable pack containing a
retained body.

## Typed distill

Requires the `local` or `composite` backend. With `profile` omitted, `null`,
or `brief`, `artifact_distill` requires `id` and returns its existing
deterministic artifact digest. `artifact_distill_many` is likewise unchanged.
For an evidence-backed record, use a named profile or `auto`.

| Skill | Arguments |
| --- | --- |
| `artifact_distill` | Exactly one of `id`, `document_id`, or `blob_id`. Typed options: `profile`, `version_id` (with `document_id`), `page` or `pages`, `purpose`, `model`, and `cache` (default `true`). |
| `distill_many` | `profile` (required), `model` (optional), and one of `ids`, `document_id` or `blob_id` (optionally with `page` or `pages`), or `query` plus `project`. A document batch may pin `version_id`. Returns `job_id` and the number of `items`. |
| `distill_status` | `job_id`. Returns totals, progress, and each item's source, status, artifact ID or error. Unfinished items resume when the Store agent restarts. |
| `distill_search` | `query` (FTS5 expression), `field` (dotted path), `value` (case-insensitive substring), `profile`, `project`, `limit` (default 20, max 100). With `field`, use `min`/`max` for numeric bounds or `from`/`to` for ISO date bounds. All bounds are inclusive and may be one-sided. Filters combine with AND. An array does not add an index to a search path: e.g. `field=grantees.name`, `value=Reed`. |

Built-in profiles: `deed`, `will`, `probate_estate`, `court_case`,
`obituary_funeral`, `military`, `census`, `county_history_bio`, `directory_atlas`,
`map_plat`, and `generic`. `auto` tries distinct keyword matches first, then
uses the classifier model for ties or no matches, returning a profile and confidence.

For documents and blobs, Store reads selected `Page N` sections from the
current extraction unless a document version is pinned. Raw text artifacts
are page 1. A batch processes one item at a time in the dispatcher's `batch`
queue, with one item per selected document page or indexed search hit.
Synchronous requests use the `default` queue. If the dispatcher is temporarily
unavailable, the batch item remains pending with a `retry_at` timestamp. Other
ready items can run while it backs off, up to ten minutes between attempts.

Each non-null fact includes its value, the source quote, and `{page, start,
end}` offsets into that page's text (zero-based characters, exclusive end).
The span proves the provenance of the quote for each value. Quotes must match
whole words or a whole number, allowing only whitespace and case differences.
Profiles may declare `value_rules` checks for particular values. Facts that
cannot be verified become null and are listed with `path` and `reason` in
`dropped_fields`. Verified facts must pass the profile schema. The digest uses
verified fields only, and `needs_review` is true if any selected OCR page is flagged.

For fields with a normalizer, Store keeps `value`, `evidence`, and `span` as
before and adds `normalized` without another model call. These annotations
are extra keys on stored facts, beyond the profile schema used to validate
the underlying fact. The result must be supported by the evidence quote.
`money`, `number` (including acres), and `year` return JSON numbers; `date`
returns an ISO string (`YYYY`, `YYYY-MM`, or `YYYY-MM-DD`). Dates and years
carry `normalize_precision` and are normalized only for years 1500–2100.
Explicit Old Style (Julian) dates are not normalized or converted. A failed
or ambiguous parse keeps the original fact with `normalized: null` and a
`normalize_reason`. Field search returns the artifact, document and version
IDs, page, path, value, span, and any normalization annotation. Date ranges
match partial dates that overlap the requested range: `field=signing_date`,
`from=1854`, `to=1854` finds a deed signed that year. For a dollar amount,
use `field=consideration`, `min=200`, `max=300`. Older typed records keep their
original values and remain text-searchable; re-distill them to enable range
search.

Typed results are saved as `distillation` artifacts. Set `purpose` to select
a specific subject or entry on a page. Store reuses results on the same
content version, page set, profile version, model, and `purpose`, with
`cached: true` on reuse. Use `cache: false` to force a fresh extraction.

```yaml
distill:
  dispatcher_url: http://127.0.0.1:8790
  model: qwen2.5:7b
  classifier_model: null  # defaults to the configured model
  timeout_s: 120
  num_ctx: 16384          # context available to each dispatcher call
  num_predict: 4096       # token budget reserved for the response
  profile_dirs: []        # paths relative to the Store config file
```

Store rejects prompts estimated to exceed the context left after reserving
response tokens. Pass a smaller `pages` selection if this happens. On a
generation length stop, Store retries once with a doubled response budget
(up to 8192 tokens) if it fits in the same context.

For privacy, Store refuses non-loopback dispatcher addresses and restricts
dispatch to local engines. `qwen2.5:7b` is the default because it supports
schema-constrained extraction and a quantized 7B model leaves more room for
OCR context on an 11 GB GPU than the larger alternatives.

Site-local `.yaml` or `.yml` profiles declare `name`, `version`, `description`,
`classify_hints` (keywords or `re:`-prefixed regular expressions), `schema`
(JSON Schema), a concise `prompt`, and `examples` with `text` and `output`.
An optional `value_rules` list pairs a `value_pattern` with an
`evidence_must_match` regular expression. Both patterns are case-insensitive;
when the first matches a value, the second must match its source quote.
A fact schema should allow null or an object with `value`, `evidence`, and
`span`; omit `span` from examples because Store derives it. A field schema can
declare `normalize: money`, `date`, `number` (`acres` is an alias), or `year`
next to its `type` or `$ref`. Do not include the resulting annotations in
examples; Store derives them after evidence verification. A same-named profile
replaces an existing one only with `override: true`. Increment `version` when
changing a profile to invalidate old records lazily.

## Phase status

- **Phase 1 — scaffold** ✅ shipped (PR #1).
- **Phase 2 — artifact read skills** ✅ shipped (PR #3).
- **Phase 3 — viewer mode** ✅ shipped (PR #2).
- **Phase 4a — local write surface** ✅ shipped (PR #4).
- **Phase 4b — composite backend + migration** ✅ shipped.
- **Phase 4c** — deprecate bus's `bus_artifact_*` HTTP routes
  once operators have run the migration. _Open._
- **Phase 5 — researcher integration** — _open_. Wires
  `fr_researcher_000ad07c`'s `stage_payload` / `ingest_from_artifact`
  through the store once writes land.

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
  They consume artifacts today; once store owns the backend, they'll
  route through the store agent's skills instead of
  `bus_artifact_*`.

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

`display` starts the viewer on `127.0.0.1` at an ephemeral port.
For a remote browser, either forward that port over SSH or set
`viewer.host` in the store config to a private LAN or VPN interface
address and restart the agent. The viewer serves plain HTTP without
authentication; don't expose it to the public internet or share
session URLs beyond their intended audience.

## Review queue

Review requires `artifacts.backend: local` or `composite`. Set
`viewer.reviewer: "Alex Rivera"` and call `store.review_open()` to get the queue
URL. The review listener binds only `127.0.0.1`, regardless of `viewer.host`.
On a headless host, forward the **same** port over SSH and open the returned URL
locally. Review assumes a trusted local user and Bus; there is no sign-in. The
configured name is recorded on every verdict. Pages load no third-party assets
and POSTs require the current browser session's CSRF token.

The queue sorts lowest confidence first. Filter by owner, kind, confidence band,
or status. On an item, press <kbd>C</kbd> to confirm, <kbd>R</kbd> to reject,
<kbd>D</kbd> to defer, or <kbd>N</kbd> for the next matching item. History can be
filtered by item or reviewer. Calibration is the fraction of agreeing pairs
of distinct reviewers, grouped by kind and confidence band (`low` < 0.5,
`medium` < 0.8, otherwise `high`). It compares each reviewer's latest
non-deferred judgment of the same item and proposed fields within that band.
Edits agree only when the submitted values match. A single reviewer's verdicts
yield “Not enough judgments,” not 100% agreement.

### Owner contract (push)

Owners push items on the trusted Bus; the Store does not poll owners.
Call `store.review_publish(items: ReviewItem[])` (1–100 per atomic batch):

```json
{
  "item_id": "genealogy-primary:person:123",
  "owner_agent": "genealogy-primary",
  "kind": "person_name",
  "title": "Name in registry",
  "confidence": 0.42,
  "status": "pending",
  "summary": "Verify the name from the source.",
  "sensitivity": "private",
  "fields": {"name": "A. Stone", "year": 1893},
  "sources": ["blob_0123456789abcdef01234567"],
  "actions": ["confirm", "reject", "edit", "defer"],
  "created_at": 1800000000,
  "field_schema": {
    "type": "object",
    "properties": {"name": {"type": "string", "minLength": 1}},
    "required": ["name"]
  }
}
```

`created_at` is UTC epoch seconds; `confidence` is a number from 0 through 1.
`item_id` is globally unique and `owner_agent` is the exact Bus agent ID.
The owner and kind of an existing item cannot change. IDs, kind and status use
up to 160 ASCII letters, digits, dots, underscores, colons, or hyphens, beginning
with an alphanumeric character. `store-ocr` and the `ocr_review_` prefix are reserved.
`fields` is a JSON object. `sources` lists blob IDs, artifact IDs, or HTTP(S)
links (never fetched as review assets). `actions` is a unique subset of the
four shown. Only `pending` and `deferred` items accept decisions. All shown
fields except `field_schema` and `sensitivity` are required. Sensitivity accepts
`"public"` or `"private"` and defaults to `"private"`. An item is effectively
private if either the item or any of its Store blob or artifact sources is
private. Changing the declared sensitivity on republication advances the item
version. `edit` requires a Draft 2020-12
object `field_schema` with named `properties` for the editable fields only.
Reference keywords, custom dialects, and regex keywords are not supported.
The Store validates the proposed editable values merged with the submitted edit.

Publishing returns `{items: [{item_id, status, version}]}`. Version starts at 1.
Replaying an identical publication is a no-op, even after a decision. Changed
publications increment the version. To reopen an unchanged proposal, publish
`status: "pending"` with `expected_version` equal to the current Store version.
A stale `expected_version` returns an error and `current` state without changing
the batch. `store.review_list(owner_agent?, kind?, band?, status?, offset?, include_text?)`
returns items, versions, band `counts`, and `next_offset`. Responses are capped at
the Store response limit; use `next_offset` even when the page has fewer than 50
items. OCR page text is omitted unless `include_text: true`. The default status
filter is unset; `open` selects pending and needs-re-review items.
`store.review_history(item_id?, reviewer?, offset?)` returns verdicts with their
delivery status. Untrusted callers see private items' titles, summaries and
fields as null in review listings, and notes, edited fields and previous
fields as null in verdict history. The loopback viewer and owners receiving
verdicts can still see the full values.

### Verdict delivery

The Store appends the verdict and previous values before contacting the owner.
An edit is a decision, not a direct write to owner data. If the displayed
`expected_status` or `expected_version` changed, the browser POST returns HTTP
409 with the current state and records no decision. An identical re-submit
with the same `verdict_id` returns the original decision without appending
another verdict, even after the item changed. Other reuse of the ID is rejected.

Each external owner implements `review_apply(verdict: object)`. Its argument is:

```json
{
  "verdict_id": "a-unique-store-verdict-id",
  "item_id": "genealogy-primary:person:123",
  "owner_agent": "genealogy-primary",
  "action": "edit",
  "edited_fields": {"name": "Ada Stone"},
  "note": "Compared with the scan.",
  "reviewer": "Alex Rivera",
  "decided_at": 1800000100,
  "expected_status": "pending",
  "expected_version": 1,
  "previous": {
    "status": "pending",
    "version": 1,
    "confidence": 0.42,
    "fields": {"name": "A. Stone", "year": 1893}
  }
}
```

`expected_status` and `expected_version` describe the Store snapshot, not the
owner's DB version. Compare `previous.fields` or your own revision mapping with
the current proposal. Persist `verdict_id` atomically with the owner's write so
repeated deliveries have one effect. Non-edit actions use `edited_fields: {}`.
The owner may record `defer` without changing the proposal. Return one of:

| Owner result | Store behavior |
| --- | --- |
| `{"applied": true}` | Delivered. Also return this for an already applied `verdict_id`. |
| `{"applied": false, "error": {"code": "unavailable", "message": "…"}}` | Pending and visible. Transport failures and timeouts behave the same way. Retries after 5, 10, 20, 40, 80, 160, then 300 seconds between attempts; pending deliveries survive restart. |
| `{"applied": false, "error": {"code": "stale", "message": "…"}}` | Mark the verdict stale; do not retry. If the Store item has not already moved on, increment its version and return it to the open queue as `needs_review`. Publish the current proposal to reopen it. |
| `{"applied": false, "error": {"code": "permanent", "message": "…"}}` | Mark the verdict failed and show the owner's message. The reviewer can retry that same verdict only if no newer verdict for the item has been delivered; no automatic retry. Invalid owner responses are also marked failed. |

Pending deliveries for an item are attempted in order. Routes:

- `GET /review` — queue.
- `GET /review/item/<item_id>` — sources, fields, actions and delivery issues.
- `POST /review/item/<item_id>` — append a verdict.
- `GET /review/history?item_id=&reviewer=` — verdict and delivery history.
- `GET /review/calibration` — agreement by kind and band.
- `POST /review/verdict/<verdict_id>/retry` — retry a failed delivery.

### OCR reviews and demo

The built-in `store-ocr` owner exposes selected OCR pages flagged
`needs_review` as `ocr_page` items, one per raw blob page, with thumbnails and
highlighted low-confidence words. Actions are confirm, edit and reject. An edit
is applied in the ledger and returned on that exact OCR page as
`review_correction: {text, verdict_id, reviewer, decided_at}` in
`doc_extraction_get`. The original text, offsets, FTS index, and extraction
versions are unchanged. Use `pages` to narrow the response or
`include_review_corrections: false` for OCR-only output.

Run `python scripts/review_demo.py` in an installed Store environment for
synthetic data in a temporary Store. It prints its loopback URL.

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
