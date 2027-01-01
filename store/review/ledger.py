"""Transactional review state, immutable decisions and their delivery outbox."""

from __future__ import annotations

import json
import time
from collections import Counter, defaultdict

from store.docs.retrieve import budget_error, wire_size
from store.docs.storage import _write
from store.review import ocr
from store.sensitivity import PRIVATE, Sensitivity, private_view
from store.review.items import ACTIONS, BANDS, OCR_OWNER, OCR_PREFIX, OPEN, Invalid, Stale, band, check_edit, dump, identifier, validate

_ITEM = """SELECT i.*, EXISTS(SELECT 1 FROM review_verdicts v JOIN review_delivery d USING(seq)
                        WHERE v.item_id = i.item_id AND d.delivered_at IS NULL
                        AND d.last_error IS NOT 'stale' AND d.last_error IS NOT 'permanent') AS delivery_pending
           FROM review_items i"""
_NEWER_DELIVERED = """SELECT 1 FROM review_verdicts later JOIN review_delivery sent USING(seq)
                      WHERE later.item_id = v.item_id AND later.seq > v.seq AND sent.delivered_at IS NOT NULL"""
_VERDICT = f"""SELECT v.*, i.owner_agent, i.payload_json, d.attempted, d.next_attempt, d.delivered_at, d.last_error, d.error_message,
                     d.last_error = 'permanent' AND NOT EXISTS ({_NEWER_DELIVERED}) AS retryable
              FROM review_verdicts v JOIN review_items i USING(item_id) JOIN review_delivery d USING(seq)"""
PAGE_SIZE = 50


def _item(row):
    return {"sensitivity": "private", **json.loads(row["payload_json"]), "status": row["status"], "version": row["version"],
            "delivery_pending": bool(row["delivery_pending"])}


def _verdict(row):
    previous = json.loads(row["previous_json"])
    previous.pop("sensitivity", None)
    previous.pop("sources", None)
    return {
        "verdict_id": row["verdict_id"], "item_id": row["item_id"], "owner_agent": row["owner_agent"],
        "action": row["action"], "edited_fields": json.loads(row["edited_json"]), "note": row["note"],
        "reviewer": row["reviewer"], "decided_at": row["decided_at"],
        "expected_status": previous["status"], "expected_version": previous["version"], "previous": previous,
    }


def _private_item(policy, item):
    return item.get("sensitivity", "private") == "private" or any(
        policy.private(blob_id=source) if source.startswith("blob_") else policy.private(artifact_id=source)
        for source in item.get("sources", ()) if not source.startswith(("https://", "http://"))
    )


def _redact_item(item):
    return private_view(item, keep=("item_id", "owner_agent", "kind", "confidence", "status", "version"),
                        hide=("title", "summary", "fields"))


class Ledger:
    def __init__(self, connection, *, clock=time.time):
        self.connection = connection
        self.clock = clock

    @staticmethod
    def _read_item(conn, item_id):
        return conn.execute(f"{_ITEM} WHERE i.item_id = ?", (item_id,)).fetchone()

    def publish(self, items, *, allow_private=True):
        if not isinstance(items, list) or not 1 <= len(items) <= 100:
            raise Invalid("items must be a list of between 1 and 100 review items")
        parsed = [validate(item) for item in items]
        if len({item["item_id"] for item, _, _ in parsed}) != len(parsed):
            raise Invalid("Duplicate item_id in publication")
        published = []
        with self.connection() as conn, _write(conn):
            for item, encoded, expected_version in parsed:
                item_id = item["item_id"]
                row = self._read_item(conn, item_id)
                if row is None:
                    if expected_version is not None:
                        raise Stale({"item_id": item_id, "status": "unavailable", "version": 0})
                    conn.execute("INSERT INTO review_items VALUES (?, ?, ?, ?, ?, 1, ?)", (
                        item_id, item["owner_agent"], item["kind"], item["confidence"], item["status"], encoded,
                    ))
                    version, status = 1, item["status"]
                else:
                    if row["owner_agent"] != item["owner_agent"] or row["kind"] != item["kind"]:
                        raise Invalid("Existing item owner and kind cannot change")
                    version, status = row["version"], row["status"]
                    if expected_version is not None and expected_version != version:
                        current = _item(row)
                        if not allow_private and _private_item(Sensitivity(conn), current):
                            current = _redact_item(current)
                        raise Stale(current)
                    previous = {"sensitivity": "private", **json.loads(row["payload_json"])}
                    if item != previous or (expected_version is not None and status != item["status"]):
                        version, status = version + 1, item["status"]
                        conn.execute("""UPDATE review_items SET confidence = ?, status = ?, version = ?, payload_json = ?
                                        WHERE item_id = ?""", (item["confidence"], status, version, encoded, item_id))
                published.append({"item_id": item_id, "status": status, "version": version})
        return published

    def get(self, item_id):
        with self.connection() as conn:
            return self._get(conn, item_id)

    def _get(self, conn, item_id):
        row = self._read_item(conn, item_id)
        if row is not None:
            return _item(row)
        if item_id.startswith(OCR_PREFIX):
            return next(ocr.pages(conn, item_id=item_id, with_text=True), None)
        return None

    def queue(self, *, owner_agent="", kind="", band_name="", status="", offset=0, include_text=False, after="",
              byte_limit=None, allow_private=True):
        if band_name and band_name not in BANDS:
            raise Invalid("Unknown confidence band")
        if type(offset) is not int or offset < 0:
            raise Invalid("offset must be a nonnegative integer")
        with self.connection() as conn:
            where, args = [], []
            for column, value in (("owner_agent", owner_agent), ("kind", kind), ("status", status)):
                if column == "status" and value == "open":
                    where.append("i.status IN ('pending', 'needs_review')")
                elif value:
                    where.append(f"i.{column} = ?")
                    args.append(value)
            clause = " WHERE " + " AND ".join(where) if where else ""
            candidates = [_item(r) for r in conn.execute(_ITEM + clause, args)]
            if (owner_agent in ("", OCR_OWNER) and kind in ("", "ocr_page") and status in ("", "open", "pending")):
                decided = {r[0] for r in conn.execute("SELECT item_id FROM review_items WHERE owner_agent = ?", (OCR_OWNER,))}
                candidates.extend(item for item in ocr.pages(conn) if item["item_id"] not in decided)
            counts = dict.fromkeys(BANDS, 0)
            matched = []
            for item in candidates:
                item_band = band(item["confidence"])
                counts[item_band] += 1
                if not band_name or item_band == band_name:
                    matched.append(item)
            matched.sort(key=lambda item: (item["confidence"], item["created_at"], item["item_id"]))
            if after:
                offset = next((i + 1 for i, item in enumerate(matched) if item["item_id"] == after), 0)
            selected = []
            result = {"items": selected, "counts": counts, "next_offset": None}
            size = wire_size(result) if byte_limit is not None else 0
            end = offset
            policy = Sensitivity(conn)
            for item in matched[offset:offset + PAGE_SIZE]:
                hidden = _private_item(policy, item)
                if hidden and not allow_private:
                    item = _redact_item(item)
                elif item["owner_agent"] == OCR_OWNER:
                    if include_text and not item["fields"]:
                        item = self._get(conn, item["item_id"])
                    elif not include_text and item["fields"]:
                        item["fields"].pop("text", None)
                if hidden and allow_private:
                    item["sensitivity"] = "private"
                if byte_limit is not None:
                    size += wire_size(item) + (2 if selected else 0)
                    cursor_size = len(str(end + 1)) - 4 if end + 1 < len(matched) else 0
                    if size + cursor_size > byte_limit:
                        if not selected:
                            raise budget_error()
                        break
                selected.append(item)
                end += 1
            result["next_offset"] = end if end < len(matched) else None
            return result

    def decide(self, item_id, *, verdict_id, expected_status, expected_version, action, edited_fields, note, reviewer):
        identifier(verdict_id, "verdict_id")
        if type(expected_version) is not int or expected_version < 1 or not isinstance(expected_status, str):
            raise Invalid("Expected the page's status and version")
        if not isinstance(action, str) or action not in ACTIONS or not isinstance(note, str) or len(note) > 4000:
            raise Invalid("Invalid action or note (maximum 4,000 characters)")
        if not isinstance(edited_fields, dict) or (action != "edit" and edited_fields):
            raise Invalid("Only an edit can submit edited_fields")
        encoded = dump(edited_fields)
        if len(encoded.encode("utf-8")) > 4 * 1024 * 1024:
            raise Invalid("Edit exceeds 4 MiB")
        with self.connection() as conn, _write(conn):
            prior = conn.execute(f"{_VERDICT} WHERE verdict_id = ?", (verdict_id,)).fetchone()
            if prior is not None:
                saved = _verdict(prior)
                if (saved["item_id"], saved["expected_status"], saved["expected_version"], saved["action"],
                    prior["edited_json"], saved["note"], saved["reviewer"]) != (
                        item_id, expected_status, expected_version, action, encoded, note, reviewer):
                    raise Invalid("verdict_id has already been used for a different decision")
                return saved
            item = self._get(conn, item_id)
            if item is None or (item["status"], item["version"]) != (expected_status, expected_version):
                raise Stale(item or {"item_id": item_id, "status": "unavailable", "version": 0})
            if item["status"] not in OPEN or action not in item["actions"]:
                raise Invalid("This item does not allow that action in its current state")
            if action == "edit":
                check_edit(item, edited_fields)
            builtin = item["owner_agent"] == OCR_OWNER
            if builtin:
                conn.execute("INSERT INTO review_items VALUES (?, ?, ?, ?, ?, ?, ?)", (
                    item_id, OCR_OWNER, item["kind"], item["confidence"], item["status"], item["version"], dump(item),
                ))
            now = self.clock()
            previous = {name: item[name] for name in ("status", "version", "confidence", "fields",
                                                      "sensitivity", "sources")}
            seq = conn.execute(
                """INSERT INTO review_verdicts(verdict_id, item_id, reviewer, kind, band, action, decided_at,
                                               previous_json, edited_json, note) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (verdict_id, item_id, reviewer, item["kind"], band(item["confidence"]), action, now,
                 dump(previous), encoded, note),
            ).lastrowid
            # The internal OCR owner uses the applied ledger entry itself as its correction.
            conn.execute("INSERT INTO review_delivery(seq, next_attempt, delivered_at) VALUES (?, ?, ?)",
                         (seq, now, now if builtin else None))
            conn.execute("UPDATE review_items SET status = ?, version = version + 1 WHERE item_id = ?",
                         (ACTIONS[action], item_id))
            return _verdict(conn.execute(f"{_VERDICT} WHERE seq = ?", (seq,)).fetchone())

    def history(self, *, item_id="", reviewer="", offset=0, allow_private=True, byte_limit=None):
        if type(offset) is not int or offset < 0:
            raise Invalid("offset must be a nonnegative integer")
        with self.connection() as conn:
            rows = conn.execute(
                f"""{_VERDICT} WHERE (? = '' OR v.item_id = ?) AND (? = '' OR v.reviewer = ?)
                    ORDER BY v.seq DESC LIMIT ? OFFSET ?""", (item_id, item_id, reviewer, reviewer, PAGE_SIZE + 1, offset),
            )
            policy = Sensitivity(conn)
            verdicts = []
            result = {"verdicts": verdicts, "next_offset": None}
            size = wire_size(result) if byte_limit is not None else 0
            for index, row in enumerate(rows):
                if index == PAGE_SIZE:
                    result["next_offset"] = offset + index
                    break
                verdict = {**_verdict(row), "attempted": row["attempted"], "delivered_at": row["delivered_at"],
                           "next_attempt": row["next_attempt"], "last_error": row["last_error"],
                           "error_message": row["error_message"], "retryable": bool(row["retryable"]),
                           "delivery_status": ("delivered" if row["delivered_at"] is not None else
                                               {"stale": "stale", "permanent": "failed"}.get(row["last_error"], "pending"))}
                hidden = (_private_item(policy, json.loads(row["previous_json"]))
                          or _private_item(policy, json.loads(row["payload_json"])))
                verdict.update(kind=row["kind"], sensitivity="private" if hidden else "public")
                if hidden and not allow_private:
                    verdict.update(PRIVATE, edited_fields=None, note=None, error_message=None)
                    verdict["previous"]["fields"] = None
                if byte_limit is not None:
                    size += wire_size(verdict) + (2 if verdicts else 0)
                    if size + max(0, len(str(offset + index + 1)) - 4) > byte_limit:
                        if not verdicts:
                            raise budget_error()
                        result["next_offset"] = offset + index
                        break
                verdicts.append(verdict)
        return result

    def calibration(self):
        # One judgment per reviewer of a proposal. Deferrals do not express agreement.
        with self.connection() as conn:
            rows = conn.execute("""WITH latest AS (
                SELECT item_id, kind, band, action, edited_json, json_extract(previous_json, '$.fields') AS proposal,
                       row_number() OVER (PARTITION BY item_id, kind, band, reviewer,
                           json_extract(previous_json, '$.fields') ORDER BY seq DESC) AS choice
                FROM review_verdicts WHERE action <> 'defer'
            ) SELECT kind, band, item_id, proposal, action, edited_json FROM latest WHERE choice = 1""").fetchall()
        judgments = defaultdict(Counter)
        for kind, confidence_band, item_id, proposal, action, edited in rows:
            judgments[kind, confidence_band, item_id, proposal][action, edited] += 1
        totals = defaultdict(lambda: [0, 0])
        for (kind, confidence_band, _, _), votes in judgments.items():
            total = sum(votes.values())
            totals[kind, confidence_band][0] += sum(n * (n - 1) // 2 for n in votes.values())
            totals[kind, confidence_band][1] += total * (total - 1) // 2
        return [{"kind": kind, "band": confidence_band, "agreements": agree, "pairs": pairs,
                 "rate": agree / pairs if pairs else None}
                for (kind, confidence_band), (agree, pairs) in sorted(totals.items())]

    def due(self):
        with self.connection() as conn:
            row = conn.execute(
                f"""{_VERDICT} WHERE d.delivered_at IS NULL
                     AND d.last_error IS NOT 'stale' AND d.last_error IS NOT 'permanent' AND NOT EXISTS (
                       SELECT 1 FROM review_verdicts earlier JOIN review_delivery pending USING(seq)
                       WHERE earlier.item_id = v.item_id AND earlier.seq < v.seq AND pending.delivered_at IS NULL
                       AND pending.last_error IS NOT 'stale' AND pending.last_error IS NOT 'permanent'
                   ) ORDER BY d.next_attempt, v.seq LIMIT 1""",
            ).fetchone()
        if row is None:
            return None, None
        wait = row["next_attempt"] - self.clock()
        return ((row["seq"], row["attempted"], _verdict(row)), 0) if wait <= 0 else (None, wait)

    def record_delivery(self, seq, attempted, error, message=None):
        now = self.clock()
        with self.connection() as conn, _write(conn):
            conn.execute("""UPDATE review_delivery SET attempted = attempted + 1, next_attempt = ?, delivered_at = ?,
                            last_error = ?, error_message = ? WHERE seq = ?""",
                         (now + min(5 * 2 ** min(attempted, 6), 300), now if error is None else None, error, message, seq))
            if error == "stale":
                conn.execute("""UPDATE review_items SET status = 'needs_review', version = version + 1
                                WHERE item_id = (SELECT item_id FROM review_verdicts WHERE seq = ?)
                                  AND version = (SELECT json_extract(previous_json, '$.version') + 1
                                                 FROM review_verdicts WHERE seq = ?)""", (seq, seq))

    def retry(self, verdict_id):
        identifier(verdict_id, "verdict_id")
        with self.connection() as conn, _write(conn):
            result = conn.execute(
                f"""UPDATE review_delivery SET next_attempt = ?, last_error = NULL, error_message = NULL
                    WHERE last_error = 'permanent' AND seq = (
                        SELECT v.seq FROM review_verdicts v
                        WHERE v.verdict_id = ? AND NOT EXISTS ({_NEWER_DELIVERED})
                    ) RETURNING seq""", (self.clock(), verdict_id),
            ).fetchone()
            if result is None:
                raise Invalid("Only failed verdicts without a newer delivered decision can be retried")
            return conn.execute("SELECT item_id FROM review_verdicts WHERE seq = ?", (result[0],)).fetchone()[0]
