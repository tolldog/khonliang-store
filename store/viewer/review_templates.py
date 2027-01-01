"""Self-contained review pages; no external assets or client-side dependencies."""

from datetime import datetime, timezone
from html import escape
from urllib.parse import quote, urlencode, urlsplit

from store.review.items import BANDS, dump
from store.viewer.renderers import render

_STYLE = """
:root{font:16px/1.55 system-ui,sans-serif;color:#1b283b;background:#f0f3f8;color-scheme:light}
*{box-sizing:border-box}body{margin:0}header{background:#17253b;color:#dce8fa;padding:1rem max(4vw,1rem);display:flex;gap:2rem;align-items:center;flex-wrap:wrap}header strong{color:white}nav{display:flex;gap:1rem}header a{color:#cde4ff}header small{margin-left:auto}main{max-width:1400px;margin:auto;padding:2rem max(4vw,1rem)}a{color:#22599b}h1,h2,p{margin-top:0}h1{line-height:1.18;margin-bottom:.6rem;font-size:2rem}h2{font-size:1.2rem}small,.muted{color:#52627b}header small{color:inherit}.panel{background:white;border:1px solid #d4ddea;border-radius:12px;padding:1.2rem;min-width:0}.filters,.actions,.badges,.pager{display:flex;flex-wrap:wrap;gap:.8rem;align-items:end;margin:1rem 0}.filters label{min-width:8rem}label{display:block;font-weight:600}input,textarea,select,button{font:inherit;color:inherit;padding:.45rem .65rem;border:1px solid #a6b7ce;border-radius:6px;background:white;max-width:100%}textarea{display:block;width:100%;margin:.3rem 0 .9rem;min-height:4rem}button{cursor:pointer;font-weight:650}button.primary{color:white;background:#22599b;border-color:#22599b}button.reject{color:#8a2536}button:hover{filter:brightness(.93)}.chip{background:#e6edf9;color:#24395a;padding:.15rem .65rem;border-radius:1rem;display:inline-block}.pending{background:#ffefca;color:#734909}.grid{display:grid;grid-template-columns:minmax(0,1.15fr) minmax(0,1fr);gap:1.2rem;align-items:start}table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:.73rem .5rem;border-bottom:1px solid #e1e7f0;vertical-align:top}th{font-size:.8rem;text-transform:uppercase;letter-spacing:.05em;color:#52627b}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#f4f6fa;border-radius:6px;padding:.8rem}mark{background:#ffde87;padding:0 .12em}img.source{width:100%;height:auto;border:1px solid #dbe2ed;border-radius:6px}kbd{background:#e8edf5;color:#263952;border-radius:4px;padding:0 .25em}.alert{border-left:4px solid #b85c25;padding:.5rem .75rem;background:#fff2df}.scroll{overflow:auto}.source-ref{overflow-wrap:anywhere}.back{margin-bottom:1rem}@media(max-width:820px){.grid{grid-template-columns:1fr}}
"""
_STYLE += """
.source-preview{margin:0 0 1rem}.source-preview img{display:block}
.source-preview figcaption{padding:.3rem 0;color:#52627b}
"""
_KEYS = """
document.addEventListener('keydown', event => {
  if (event.defaultPrevented || event.repeat || event.ctrlKey || event.metaKey || event.altKey ||
      event.target.closest('input, textarea, select, button, [contenteditable], a')) return;
  const control = document.querySelector('[data-key="' + ({c:'c',r:'r',d:'d',n:'n'}[event.key] || '-') + '"]');
  if (control) { event.preventDefault(); control.click(); }
});
"""


def url(path="/review", **params):
    query = urlencode({k: v for k, v in params.items() if v != "" and v is not None})
    return f"{path}?{query}" if query else path


def item_url(item_id, **params):
    return url(f"/review/item/{quote(item_id, safe='')}", **params)


def link(href, label, *, extra=""):
    return f'<a href="{escape(href)}"{extra}>{escape(label)}</a>'


def page(title, content, reviewer, nonce, *, keys=False):
    script = f'<script nonce="{nonce}">{_KEYS}</script>' if keys else ""
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{escape(title)} · Store Review</title>
<style nonce="{nonce}">{_STYLE}</style></head><body><header><strong>Store Review</strong><nav aria-label="Review">
<a href="/review">Queue</a><a href="/review/history">History</a><a href="/review/calibration">Calibration</a>
</nav><small>Reviewer: {escape(reviewer)}</small></header><main>{content}</main>{script}</body></html>'''


def _select(name, label, options, value):
    rendered = ''.join(f'<option value="{escape(key)}"{" selected" if key == value else ""}>{escape(text)}</option>'
                       for key, text in options)
    return f'<label>{label}<br><select name="{name}">{rendered}</select></label>'


def _pager(path, params, offset, next_offset):
    previous = link(url(path, **params, offset=max(0, offset - 50)), "← Previous page") if offset else ""
    following = link(url(path, **params, offset=next_offset), "Next page →") if next_offset is not None else ""
    return f'<div class="pager">{previous}{following}</div>'


def queue(data, filters, offset):
    counts = ''.join(f'<span class="chip">{name.title()} · {data["counts"][name]}</span>' for name in BANDS)
    bands = _select("band", "Confidence band", [("", "All bands"), *((b, b.title()) for b in BANDS)], filters["band"])
    statuses = [("open", "Open queue"), ("all", "All statuses"), ("needs_review", "Needs re-review"),
                *((s, s.title()) for s in ("pending", "deferred", "confirmed", "rejected", "edited"))]
    if filters["status"] not in dict(statuses):
        statuses.append((filters["status"], filters["status"]))
    status = _select("status", "Status", statuses, filters["status"])
    rows = []
    for item in data["items"]:
        delivery = ' <span class="chip pending">Delivery pending</span>' if item.get("delivery_pending") else ""
        rows.append(f'''<tr><td>{link(item_url(item['item_id'], **filters), item['title'])}<br>
<small>{escape(item['summary'])}</small></td><td>{escape(item['owner_agent'])}</td><td>{escape(item['kind'])}</td>
<td>{item['confidence']:.1%}</td><td>{escape(item['status'])}{delivery}</td></tr>''')
    body = ''.join(rows) or '<tr><td colspan="5">No matching items.</td></tr>'
    return f'''<h1>Review queue</h1><p class="muted">Inspect the least confident items first.</p><div class="badges">{counts}</div>
<form class="filters" method="get" action="/review"><label>Owner<br><input name="owner_agent" value="{escape(filters['owner_agent'])}"></label>
<label>Kind<br><input name="kind" value="{escape(filters['kind'])}"></label>{bands}{status}<button>Filter</button>
{link('/review', 'Reset')}</form><section class="panel scroll"><table><thead><tr>
<th>Item</th><th>Owner</th><th>Kind</th><th>Confidence</th><th>Status</th></tr></thead><tbody>{body}</tbody></table>
{_pager('/review', filters, offset, data['next_offset'])}</section>'''


def _highlight(text, words):
    parts = []
    position = 0
    for word in sorted(words, key=lambda w: w["start"]):
        start, end = word["start"], word["end"]
        if not position <= start < end <= len(text):
            continue
        parts.append(escape(text[position:start]))
        tooltip = f"Confidence: {word['prob']:.0%}"
        if word.get("alternatives"):
            tooltip += "; alternatives: " + ", ".join(word["alternatives"])
        parts.append(f'<mark title="{escape(tooltip)}">{escape(text[start:end])}</mark>')
        position = end
    parts.append(escape(text[position:]))
    return '<pre>' + ''.join(parts) + '</pre>'


def _sources(item, get_artifact):
    parts = []
    context = item.get("ocr")
    for ref in item["sources"]:
        if ref.startswith("blob_"):
            number = context["page"] if context else 1
            blob = f"/blob/{quote(ref, safe='')}"
            src = url(f"{blob}/thumb", page=number, max_px=1024)
            parts.append(f'<figure class="source-preview"><img class="source" src="{escape(src)}" '
                         f'alt="Source page {number}" loading="eager" decoding="sync">'
                         f'<figcaption>Page {number} · {link(blob, "Open original blob")}</figcaption></figure>')
            continue
        try:
            external = urlsplit(ref)
        except ValueError:
            external = None
        if external and external.scheme in {"https", "http"} and external.netloc:
            anchor = link(ref, ref, extra=' rel="noreferrer noopener" target="_blank"')
            parts.append(f'<p class="source-ref">{anchor}</p>')
            continue
        artifact = get_artifact(ref)
        parts.append(f'<h3 class="source-ref">{escape(ref)}</h3>')
        if artifact:
            mime, body = artifact
            if mime.split(';', 1)[0].strip().lower() == 'text/vnd.graphviz':
                mime = 'text/plain'  # Do not invoke dot on material supplied by a review publisher.
            parts.append(render(mime, body, {}))
        else:
            parts.append('<p class="muted">Artifact unavailable.</p>')
    if context:
        parts.append('<h3>OCR transcript</h3>')
        parts.append(_highlight(item["fields"]["text"], context["low_confidence_words"]))
    return ''.join(parts) or '<p class="muted">No source supplied.</p>'


def detail(item, filters, next_item, csrf, verdict_id, get_artifact, verdicts):
    inputs = []
    buttons = []
    post_url = item_url(item["item_id"], **filters)
    if item["status"] in {"pending", "deferred"}:
        if "edit" in item["actions"]:
            for field, props in item["field_schema"]["properties"].items():
                present = field in item["fields"]
                value = item["fields"].get(field)
                string = (isinstance(props, dict) and props.get("type") == "string"
                          and (not present or isinstance(value, str)))
                mode = ("text" if present else "optional-text") if string else "json"
                label = field if string else f"{field} (JSON)"
                value = (value if string else dump(value)) if present else ""
                inputs.append(f'<label>{escape(label)}<textarea name="{mode}:{escape(field)}">'
                              f'\n{escape(value)}</textarea></label>')
        for action in item["actions"]:
            key = {"confirm": "c", "reject": "r", "defer": "d"}.get(action)
            shortcut = f' <kbd>{key.upper()}</kbd>' if key else ''
            key_attr = f' data-key="{key}"' if key else ''
            style = ' class="primary"' if action == "confirm" else ' class="reject"' if action == "reject" else ''
            buttons.append(f'<button type="submit" name="action" value="{action}"{key_attr}{style}>'
                           f'{action.title()}{shortcut}</button>')
    form = f'''<form method="post" action="{escape(post_url)}"><input type="hidden" name="csrf" value="{csrf}">
<input type="hidden" name="verdict_id" value="{verdict_id}"><input type="hidden" name="expected_version" value="{item['version']}">
<input type="hidden" name="expected_status" value="{escape(item['status'])}">
{''.join(inputs)}<label>Note <textarea name="note" maxlength="4000"></textarea></label>
<div class="actions">{''.join(buttons)}</div></form>''' if buttons else '<p class="muted">No actions available.</p>'
    next_link = link(item_url(next_item["item_id"], **filters), "Next item (N) →", extra=' data-key="n"') if next_item else ""
    pending = ' · <span class="chip pending">Delivery pending</span>' if item.get("delivery_pending") else ""
    displayed_fields = {k: v for k, v in item["fields"].items() if k != "text" or not item.get("ocr")}
    values = render("application/json", dump(displayed_fields).encode(), {}) if displayed_fields else ""
    failures = "".join(f'<div class="alert">{_delivery(v, csrf)}</div>' for v in verdicts
                       if v["delivery_status"] in {"stale", "failed"})
    stale = '<p class="alert">Waiting for the owner to publish the current item for re-review.</p>' if item["status"] == "needs_review" else ""
    return f'''<p class="back">{link(url(**filters), '← Queue')} · {link(url('/review/history', item_id=item['item_id']), 'Item history')}
{(' · ' + next_link) if next_link else ''}</p><h1>{escape(item['title'])}</h1><p>{escape(item['summary'])}</p>
<p class="muted">{escape(item['owner_agent'])} · {escape(item['kind'])} · {escape(item['status'])}{pending}</p>{stale}{failures}
<div class="grid"><section class="panel"><h2>Sources</h2>{_sources(item, get_artifact)}</section>
<section class="panel"><h2>Review fields · {item['confidence']:.1%} confidence</h2>{values}{form}</section></div>'''


def _when(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _delivery(verdict, csrf):
    state = verdict["delivery_status"]
    if state == "delivered":
        return '<span class="chip">Delivered</span>'
    message = escape(verdict["error_message"] or "")
    if state == "pending":
        attempts = verdict["attempted"]
        timing = f" <small>Next attempt: {_when(verdict['next_attempt'])}</small>" if attempts else ""
        return f'<span class="chip pending">Pending · {attempts} attempts</span>{timing} {message}'
    badge = f'<span class="chip pending">{state.title()}</span> {message}'
    if verdict["retryable"]:
        href = f"/review/verdict/{quote(verdict['verdict_id'], safe='')}/retry"
        badge += f'<form method="post" action="{escape(href)}"><input type="hidden" name="csrf" value="{csrf}"><button>Retry delivery</button></form>'
    return badge


def history(data, filters, offset, csrf):
    entries = []
    for v in data["verdicts"]:
        status = _delivery(v, csrf)
        entries.append(f'''<tr><td>{link(item_url(v['item_id']), v['item_id'])}<br><small>{escape(v['owner_agent'])}</small></td>
<td>{link(url('/review/history', reviewer=v['reviewer']), v['reviewer'])}<br><small>{_when(v['decided_at'])}</small></td>
<td>{escape(v['action'])}<br>{escape(v['note'])}<details><summary>Previous fields and edit</summary>
<pre>{escape(dump(v['previous']))}</pre><pre>{escape(dump(v['edited_fields']))}</pre></details></td><td>{status}</td></tr>''')
    body = ''.join(entries) or '<tr><td colspan="4">No verdicts yet.</td></tr>'
    return f'''<h1>Verdict history</h1><form class="filters" method="get" action="/review/history">
<label>Item ID<br><input name="item_id" value="{escape(filters['item_id'])}"></label>
<label>Reviewer<br><input name="reviewer" value="{escape(filters['reviewer'])}"></label><button>Filter</button></form>
<section class="panel scroll"><table><thead><tr><th>Item</th><th>Reviewer</th><th>Verdict</th><th>Delivery</th></tr></thead>
<tbody>{body}</tbody></table>{_pager('/review/history', filters, offset, data['next_offset'])}</section>'''


def calibration(data):
    lookup = {(row['kind'], row['band']): row for row in data}
    kinds = sorted({row['kind'] for row in data})
    rows = []
    for kind in kinds:
        for band in BANDS:
            match = lookup.get((kind, band))
            verdict = f"{match['rate']:.1%} ({match['agreements']}/{match['pairs']})" if match and match['pairs'] else "Not enough judgments"
            rows.append(f'<tr><td>{escape(kind)}</td><td>{band.title()}</td><td>{verdict}</td></tr>')
    body = ''.join(rows) or '<tr><td colspan="3">No judgments yet.</td></tr>'
    return f'''<h1>Reviewer calibration</h1><p class="muted">Agreement between distinct reviewers judging the same proposal.
Deferrals are excluded. Two edits agree only if they submit the same values.</p><section class="panel scroll">
<table><thead><tr><th>Item kind</th><th>Confidence band</th><th>Pairwise agreement</th></tr></thead><tbody>{body}</tbody></table></section>'''
