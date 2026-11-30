from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import respx

from checkpoint import CheckpointDB
from pusher import push_waves
from rate_limiter import AsyncTokenBucket
from storage_client import CrawlbaseClient


def test_pusher_resume_and_retry_on_429_503(tmp_path: Path) -> None:
    db = CheckpointDB(tmp_path / "state.sqlite")
    db.record_push("https://example.com/already", "rid-existing", "demo")

    urls = [
        "https://example.com/already",
        "https://example.com/new-1",
        "https://example.com/new-2",
    ]
    calls: dict[str, int] = {}

    with respx.mock(assert_all_mocked=True) as mock:
        mock.post("https://api.crawlbase.com/crawler/test-token").mock(
            return_value=httpx.Response(
                201,
                json={"name": "demo", "token_type": "tcp", "callback_url": "https://api.crawlbase.com/webhooks/x"},
            )
        )
        mock.get("https://api.crawlbase.com/crawler/test-token/demo").mock(
            return_value=httpx.Response(200, json={"name": "demo", "status": "active"})
        )
        mock.get("https://api.crawlbase.com/crawler/test-token/stats").mock(
            return_value=httpx.Response(
                200,
                json={"crawlers": [{"name": "demo", "waiting": 0, "concurrency": 0}]},
            )
        )

        def push_handler(request: httpx.Request) -> httpx.Response:
            target = request.url.params["url"]
            calls[target] = calls.get(target, 0) + 1
            if target == "https://example.com/new-1" and calls[target] == 1:
                return httpx.Response(429, headers={"Retry-After": "0.01"}, text="Rate limit")
            if target == "https://example.com/new-2" and calls[target] == 1:
                return httpx.Response(503, text="Upstream busy")
            return httpx.Response(200, json={"rid": f"rid-{target.rsplit('/', 1)[-1]}"})

        mock.get("https://api.crawlbase.com/").mock(side_effect=push_handler)

        async def run() -> int:
            limiter = AsyncTokenBucket(rate=30.0, capacity=1.0)
            async with CrawlbaseClient(token="test-token", limiter=limiter, base_backoff=0.01) as client:
                return await push_waves(client, db, urls, crawler_name="demo", poll_interval=0.01)

        pushed_now = asyncio.run(run())

    assert pushed_now == 2
    assert "https://example.com/already" not in calls
    assert calls["https://example.com/new-1"] == 2
    assert calls["https://example.com/new-2"] == 2
    assert db.get_pushed_urls("demo") == set(urls)
    db.close()


def test_pusher_waits_when_queue_at_cap(tmp_path: Path) -> None:
    db = CheckpointDB(tmp_path / "cap.sqlite")
    urls = ["https://example.com/a", "https://example.com/b"]
    stats_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal stats_calls
        path = request.url.path
        if request.method == "POST" and path == "/crawler/test-token":
            return httpx.Response(201, json={"name": "demo"})
        if path == "/crawler/test-token/demo":
            return httpx.Response(200, json={"name": "demo", "status": "active"})
        if path == "/crawler/test-token/stats":
            stats_calls += 1
            waiting = 100 if stats_calls == 1 else 0
            return httpx.Response(200, json={"crawlers": [{"name": "demo", "waiting": waiting}]})
        if path == "/":
            return httpx.Response(200, json={"rid": f"rid-{request.url.params['url'][-1]}"})
        return httpx.Response(404)

    async def run() -> int:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            limiter = AsyncTokenBucket(rate=30.0, capacity=1.0)
            async with CrawlbaseClient(token="test-token", limiter=limiter, client=http, base_backoff=0.01) as client:
                return await push_waves(
                    client,
                    db,
                    urls,
                    crawler_name="demo",
                    queue_cap=100,
                    wave_size=10,
                    poll_interval=0.01,
                )

    pushed_now = asyncio.run(run())
    assert pushed_now == 2
    assert stats_calls >= 2
    assert json.loads(json.dumps(sorted(db.get_pushed_urls("demo")))) == sorted(urls)
    db.close()
