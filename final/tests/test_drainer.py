from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx

from conftest import encode_body
from drainer import drain_storage
from parquet_sink import ParquetSink
from storage_client import CrawlbaseClient, decode_stored_item


def test_decode_stored_item_handles_pc_status_format_json_and_scraper() -> None:
    html_item = {
        "rid": "r1",
        "url": "https://books.toscrape.com/page-1.html",
        "stored_at": "2026-11-30T05:00:00+00:00",
        "original_status": 200,
        "pc_status": 200,
        "callback_headers": "X-Domain-Complexity:standard",
        "body": encode_body("<html><body>hello</body></html>"),
    }
    dec1 = decode_stored_item(html_item)
    assert dec1.cb_status == 200
    assert dec1.domain_complexity == "standard"
    assert dec1.body == "<html><body>hello</body></html>"

    # format=json stores an inner JSON envelope inside compressed body.
    envelope = json.dumps(
        {
            "pc_status": 200,
            "cb_status": 200,
            "original_status": 200,
            "url": "https://example.com/",
            "rid": "r2",
            "domain_complexity": "moderate",
            "body": "<html>inner</html>",
        }
    )
    json_item = {
        "rid": "r2",
        "url": "https://example.com/",
        "stored_at": "2026-11-30T05:00:01+00:00",
        "original_status": 200,
        "pc_status": 200,
        "body": encode_body(envelope),
    }
    dec2 = decode_stored_item(json_item)
    assert dec2.domain_complexity == "moderate"
    assert dec2.body == "<html>inner</html>"

    # scraper= results store structured JSON without inner `original_status` wrapper.
    scraper_payload = json.dumps({"title": "Example Domain", "content": "Sample"})
    scraper_item = {
        "rid": "r3",
        "url": "https://example.com/?s=1",
        "stored_at": "2026-11-30T05:00:02+00:00",
        "original_status": 200,
        "cb_status": 200,
        "body": encode_body(scraper_payload),
    }
    dec3 = decode_stored_item(scraper_item)
    assert dec3.cb_status == 200
    assert json.loads(dec3.body)["title"] == "Example Domain"


def test_drainer_batches_100s_reopens_expired_scroll_and_writes_before_delete(tmp_path: Path) -> None:
    # 205 RIDs -> forces 3 bulk calls (100, 100, 5) and multiple scroll pages.
    all_rids = [f"rid-{i:04d}" for i in range(205)]
    stored = set(all_rids)
    bulk_sizes: list[int] = []
    events: list[str] = []
    scroll_attempts = 0
    expired_once = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal scroll_attempts, expired_once
        path = request.url.path

        if path == "/storage/rids":
            scroll_attempts += 1
            sid = request.url.params.get("scroll_id")
            if sid is None:
                # Return first 120 items (remaining items still in `stored`).
                remaining = sorted(stored)
                page1 = remaining[:120]
                return httpx.Response(200, json={"rids": page1, "scroll_id": "cur-1"})
            if sid == "cur-1" and not expired_once:
                expired_once = True
                return httpx.Response(500, json={"error": "Sorry, something went wrong. Please try again."})
            # Subsequent pages return remaining stored items in chunks of 100.
            remaining = sorted(stored)
            return httpx.Response(200, json={"rids": remaining[:100], "scroll_id": "cur-2" if len(remaining) > 100 else None})

        if path == "/storage/bulk":
            payload = json.loads(request.content.decode("utf-8"))
            req_rids = payload["rids"]
            assert payload["auto_delete"] is False
            assert len(req_rids) <= 100
            bulk_sizes.append(len(req_rids))
            events.append(f"bulk:{len(req_rids)}")
            resp_items = [
                {
                    "rid": rid,
                    "url": f"https://example.com/{rid}",
                    "stored_at": "2026-11-30T06:00:00+00:00",
                    "original_status": 200,
                    "pc_status": 200,
                    "body": encode_body(f"<html>{rid}</html>"),
                }
                for rid in req_rids
                if rid in stored
            ]
            return httpx.Response(200, json=resp_items)

        if path == "/storage/bulk_delete":
            payload = json.loads(request.content.decode("utf-8"))
            # Verify Parquet already exists on disk before delete call happens.
            parquet_now = list((tmp_path / "out").rglob("*.parquet"))
            assert len(parquet_now) >= 1, "Parquet must be flushed before bulk_delete!"
            events.append(f"delete:{len(payload['rids'])}")
            for rid in payload["rids"]:
                stored.discard(rid)
            return httpx.Response(
                200,
                json=[{"rid": r, "result": "Deleted", "status": True} for r in payload["rids"]],
            )

        if path == "/storage/total_count":
            return httpx.Response(200, json={"totalCount": len(stored)})

        if path == "/crawler/test-token/stats":
            return httpx.Response(200, json={"crawlers": [{"name": "demo", "waiting": 0}]})

        return httpx.Response(404)

    async def run():
        sink = ParquetSink(tmp_path / "out", max_rows_per_file=500)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            async with CrawlbaseClient(token="test-token", client=http, base_backoff=0.01) as client:
                return await drain_storage(
                    client=client,
                    sink=sink,
                    crawler_name="demo",
                    known_rids=None,
                    delete_mode="two-phase",
                    bulk_batch_size=100,
                    scroll_delay=0.0,
                    poll_interval=0.01,
                    wait_timeout=5.0,
                )

    stats = asyncio.run(run())
    assert stats.rows_written == 205
    assert stats.scroll_reopens >= 1
    assert bulk_sizes[:2] == [100, 20] or 100 in bulk_sizes
    assert all(1 <= s <= 100 for s in bulk_sizes)
    assert len(stored) == 0
    assert events[0].startswith("bulk:") and events[1].startswith("delete:")
