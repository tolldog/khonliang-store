#!/usr/bin/env python3
"""Seed synthetic reviews and serve them from a temporary local Store."""

import argparse
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

import pymupdf

from store.agent import StoreAgent


async def demo():
    with TemporaryDirectory(prefix="store-review-demo-") as root:
        directory = Path(root)
        config = directory / "config.yaml"
        config.write_text('artifacts:\n  backend: local\nblobs:\n  allowed_roots: [.]\nviewer:\n  reviewer: "Alex Rivera"\n', encoding="utf-8")
        agent = StoreAgent(agent_id="review-demo", bus_url="http://127.0.0.1:1", config_path=str(config))
        original_request = agent.request

        async def request(*, agent_id, operation, args, timeout):
            if agent_id == "archive-demo" and operation == "review_apply":
                return {"result": {"applied": True}}
            return await original_request(agent_id=agent_id, operation=operation, args=args, timeout=timeout)

        agent.request = request
        try:
            path = directory / "minutes.pdf"
            with pymupdf.open() as pdf:
                for name, vote in (("Harbor Road", "approved"), ("Willow Bridge", "tabled")):
                    page = pdf.new_page(width=485, height=430)
                    page.draw_rect(page.rect, fill=(0.98, 0.95, 0.88), color=None)
                    page.insert_text((42, 57), "Cedar Point Municipal Archive", fontsize=20, fontname="tiro")
                    page.insert_text((42, 83), "COUNCIL MINUTES  /  12 MAY 1924", fontsize=10, fontname="hebo")
                    page.draw_line((42, 97), (443, 97), color=(0.57, 0.48, 0.34))
                    page.insert_text((42, 133), f"Motion: repairs to {name}\n\nThe motion was {vote} by council.\n\nClerk: L. Hale", fontsize=17, fontname="tiro")
                    page.insert_text((42, 390), "SYNTHETIC RECORD   -   DEMO ONLY", fontsize=9, fontname="hebo")
                pdf.save(path)
            blob = await agent.handle_blob_put({"path": str(path), "project": "synthetic", "owner": "archive-demo",
                                                "title": "Cedar Point council minutes", "kind": "pdf"})
            text = "Motion: repairs to Harhor Road\n\nThe motion was approved by council.\n\nClerk: L. Hale"
            start = text.index("Harhor")
            written = await agent.handle_doc_publish_extraction({
                "blob_id": blob["blob_id"], "extractor": "demo-ocr", "extractor_version": "1", "model": "synthetic",
                "pages": [{"page_no": 1, "text": text, "confidence": .29, "needs_review": True,
                           "review_reason": "The road name is uncertain; compare it with the scanned page.",
                           "low_confidence_words": [{"text": "Harhor", "prob": .29, "start": start, "end": start + 6,
                                                     "alternatives": ["Harbor"]}]},
                          {"page_no": 2, "text": "Motion: repairs to Willow Bridge. The motion was tabIed.",
                           "confidence": .64, "needs_review": True}],
            })
            if "error" in written:
                raise RuntimeError(written["error"])
            items = [{"item_id": f"demo-{n}", "owner_agent": "archive-demo", "kind": "place_name", "title": title,
                      "confidence": confidence, "status": "pending", "summary": "Verify the proposed place name.",
                      "fields": {"name": name, "record_year": 1924}, "sources": [blob["blob_id"]],
                      "actions": ["confirm", "reject", "edit", "defer"], "created_at": 1700000000 + n,
                      "field_schema": {"type": "object", "properties": {"name": {"type": "string", "minLength": 1}}}}
                     for n, (title, name, confidence) in enumerate((
                         ("Road name in repairs resolution", "Harhor Road", .43),
                         ("Bridge name in council minutes", "Willow Bridge", .85),
                     ))]
            result = await agent.handle_review_publish({"items": items})
            if "error" in result:
                raise RuntimeError(result["error"])
            print((await agent.handle_review_open({}))["url"], flush=True)
            await asyncio.Event().wait()
        finally:
            await agent.shutdown()


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    try:
        asyncio.run(demo())
    except KeyboardInterrupt:
        pass
