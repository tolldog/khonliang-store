"""At-least-once delivery of verdicts to external owners."""

from __future__ import annotations

import asyncio
import logging
import sqlite3

logger = logging.getLogger(__name__)


def _delivery_error(response):
    if not isinstance(response, dict):
        return "permanent", "Invalid response from owner"
    if "error" in response:
        return "unavailable", None
    result = response.get("result")
    if not isinstance(result, dict):
        return "permanent", "Invalid response from owner"
    if "error" not in result and result.get("applied") is True:
        return None, None
    error = result.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    if code not in ("stale", "permanent", "unavailable") or result.get("applied") is not False:
        return "permanent", "Invalid response from owner"
    message = error.get("message")
    return code, message[:4000] if isinstance(message, str) else None


class Delivery:
    def __init__(self, ledger, request):
        self.ledger = ledger
        self.request = request
        self.wake = asyncio.Event()

    async def once(self):
        """Attempt the next due verdict, returning seconds until more work (or None)."""
        job, delay = await asyncio.to_thread(self.ledger.due)
        if job is None:
            return delay
        seq, attempted, verdict = job
        try:
            response = await asyncio.wait_for(self.request(
                agent_id=verdict["owner_agent"], operation="review_apply", args={"verdict": verdict}, timeout=10,
            ), timeout=16)
            error, message = _delivery_error(response)
        except Exception:  # Network/client failures must leave a durable retry.
            error, message = "unavailable", None
        await asyncio.to_thread(self.ledger.record_delivery, seq, attempted, error, message)
        return 0

    async def run(self):
        while True:
            self.wake.clear()
            try:
                delay = await self.once()
            except sqlite3.Error:
                logger.warning("Review delivery could not read or update the outbox")
                delay = 5
            if delay == 0:
                continue
            try:
                # Also pick up committed work if a Store process was restarted or
                # the HTTP handler died between committing and signalling the wakeup.
                await asyncio.wait_for(self.wake.wait(), min(delay, 5) if delay is not None else 5)
            except TimeoutError:
                pass
