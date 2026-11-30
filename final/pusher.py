"""Resumable, wave-aware Crawlbase Storage-mode pusher capped at 30 URLs/s."""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from pathlib import Path

from checkpoint import CheckpointDB
from config import Settings
from rate_limiter import AsyncTokenBucket
from storage_client import CrawlbaseClient

logger = logging.getLogger("pusher")


def load_urls(url_file: Path, limit: int | None = None) -> list[str]:
    seen: set[str] = set()
    urls: list[str] = []
    for raw in url_file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or line in seen:
            continue
        seen.add(line)
        urls.append(line)
        if limit is not None and len(urls) >= limit:
            break
    return urls


async def push_waves(
    client: CrawlbaseClient,
    db: CheckpointDB,
    urls: list[str],
    crawler_name: str,
    fmt: str = "json",
    queue_cap: int = 100_000,
    wave_size: int = 10_000,
    concurrency: int = 15,
    queue_timeout: int | None = None,
    poll_interval: float = 15.0,
) -> int:
    await client.create_or_get_crawler(crawler_name)
    already = db.get_pushed_urls(crawler_name)
    pending = [u for u in urls if u not in already]
    logger.info(
        "Crawler=%s | input=%d | already_checkpointed=%d | remaining=%d",
        crawler_name,
        len(urls),
        len(already),
        len(pending),
    )
    if not pending:
        return 0

    sem = asyncio.Semaphore(concurrency)
    total_pushed = 0
    t0 = time.monotonic()

    for wave_idx, start in enumerate(range(0, len(pending), wave_size)):
        wave_urls = pending[start : start + wave_size]

        # Wait if the crawler queue does not yet have headroom for the next wave.
        while True:
            waiting = await client.get_waiting_count(crawler_name)
            headroom = queue_cap - waiting
            if headroom >= len(wave_urls) or headroom >= min(1_000, len(wave_urls)):
                break
            logger.info(
                "Queue headroom low (%d waiting vs cap %d); sleeping %.1fs",
                waiting,
                queue_cap,
                poll_interval,
            )
            await asyncio.sleep(poll_interval)

        # If headroom is smaller than wave_size, slice to fit safely under queue_cap.
        allowed = max(1, min(len(wave_urls), queue_cap - waiting))
        batch = wave_urls[:allowed]

        async def _push_one(target: str, w: int = wave_idx) -> None:
            nonlocal total_pushed
            async with sem:
                rid = await client.push_url(
                    url=target,
                    crawler=crawler_name,
                    fmt=fmt,
                    queue_timeout=queue_timeout,
                )
                db.record_push(
                    url=target,
                    rid=rid,
                    crawler=crawler_name,
                    wave=w,
                    fmt=fmt,
                )
                total_pushed += 1

        await asyncio.gather(*(_push_one(u) for u in batch))

        # Push any remainder from wave_urls if headroom forced a smaller slice.
        offset = len(batch)
        while offset < len(wave_urls):
            while True:
                waiting = await client.get_waiting_count(crawler_name)
                if queue_cap - waiting > 0:
                    break
                await asyncio.sleep(poll_interval)
            chunk = wave_urls[offset : offset + max(1, queue_cap - waiting)]
            await asyncio.gather(*(_push_one(u) for u in chunk))
            offset += len(chunk)

    elapsed = max(time.monotonic() - t0, 1e-6)
    logger.info(
        "Pushed %d URLs in %.2fs (%.2f URLs/s)",
        total_pushed,
        elapsed,
        total_pushed / elapsed,
    )
    return total_pushed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Push URLs to a Crawlbase Storage-mode crawler.")
    parser.add_argument("--url-file", type=Path, default=Path(__file__).with_name("urls_sample.txt"))
    parser.add_argument("--crawler", type=str, default=None)
    parser.add_argument("--db", type=Path, default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--rate", type=float, default=None)
    parser.add_argument("--wave-size", type=int, default=10_000)
    parser.add_argument("--queue-cap", type=int, default=None)
    parser.add_argument("--concurrency", type=int, default=15)
    parser.add_argument("--format", dest="fmt", default="json", choices=["json", "html"])
    parser.add_argument("--queue-timeout", type=int, default=None, help="Minutes (1..10080)")
    parser.add_argument("--js", action="store_true", help="Use CRAWLBASE_JS_TOKEN")
    return parser.parse_args()


async def main_async(args: argparse.Namespace) -> int:
    settings = Settings.from_env(use_js=args.js)
    crawler = args.crawler or settings.crawler_name
    db_path = args.db or settings.sqlite_path
    rate = args.rate if args.rate is not None else settings.push_rate_per_sec
    queue_cap = args.queue_cap if args.queue_cap is not None else settings.queue_cap

    urls = load_urls(args.url_file, limit=args.limit)
    db = CheckpointDB(db_path)
    limiter = AsyncTokenBucket(rate=rate, capacity=1.0)
    try:
        async with CrawlbaseClient(token=settings.token, limiter=limiter) as client:
            return await push_waves(
                client=client,
                db=db,
                urls=urls,
                crawler_name=crawler,
                fmt=args.fmt,
                queue_cap=queue_cap,
                wave_size=args.wave_size,
                concurrency=args.concurrency,
                queue_timeout=args.queue_timeout,
            )
    finally:
        db.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
