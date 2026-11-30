"""Step 2: Push URLs to a Storage-mode crawler at <= 30 URLs/s with SQLite checkpointing."""

from __future__ import annotations

import argparse
import asyncio
import os
import sqlite3
import time
from pathlib import Path

import httpx
from dotenv import load_dotenv

BASE_URL = "https://api.crawlbase.com"
DEFAULT_URLS = [
    "https://books.toscrape.com/catalogue/page-1.html",
    "https://books.toscrape.com/catalogue/page-2.html",
    "https://books.toscrape.com/catalogue/page-3.html",
    "https://example.com/?item=1",
    "https://example.com/?item=2",
]


class AsyncTokenBucket:
    def __init__(self, rate: float = 30.0, capacity: float = 1.0) -> None:
        self.rate = rate
        self.capacity = capacity
        # Start empty so even the first 1.0s window never exceeds `rate` calls.
        self.tokens = 0.0
        self.updated_at = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = now - self.updated_at
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                self.updated_at = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait_for = (1.0 - self.tokens) / self.rate
            await asyncio.sleep(wait_for)


def init_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pushed_urls (
            url TEXT PRIMARY KEY,
            rid TEXT NOT NULL,
            crawler TEXT NOT NULL,
            pushed_at REAL NOT NULL
        )
        """
    )
    conn.commit()
    return conn


async def push_one(
    client: httpx.AsyncClient,
    limiter: AsyncTokenBucket,
    token: str,
    crawler: str,
    url: str,
    fmt: str = "json",
    queue_timeout: int | None = None,
) -> str:
    params: dict[str, str] = {
        "token": token,
        "crawler": crawler,
        "callback": "true",
        "format": fmt,
        "url": url,
    }
    if queue_timeout:
        params["queue_timeout"] = str(queue_timeout)

    for attempt in range(5):
        await limiter.acquire()
        resp = await client.get(f"{BASE_URL}/", params=params)
        if resp.status_code == 200:
            return str(resp.json()["rid"])
        if resp.status_code in (429, 500, 502, 503, 504):
            retry_after = float(resp.headers.get("Retry-After", 1.0 * (2**attempt)))
            await asyncio.sleep(min(retry_after, 15.0))
            continue
        resp.raise_for_status()
    raise RuntimeError(f"Failed to push {url} after retries")


async def run_push(
    token: str,
    crawler: str,
    urls: list[str],
    db_path: Path,
    rate: float,
    fmt: str,
    queue_timeout: int | None,
) -> None:
    conn = init_db(db_path)
    already_pushed = {
        row[0] for row in conn.execute("SELECT url FROM pushed_urls WHERE crawler = ?", (crawler,))
    }
    pending = [u for u in urls if u not in already_pushed]
    print(f"Total URLs: {len(urls)}, already checkpointed: {len(already_pushed)}, to push: {len(pending)}")
    if not pending:
        conn.close()
        return

    limiter = AsyncTokenBucket(rate=rate, capacity=1.0)
    sem = asyncio.Semaphore(10)
    t0 = time.monotonic()
    pushed_now = 0

    async with httpx.AsyncClient(timeout=30.0) as client:
        async def worker(target: str) -> None:
            nonlocal pushed_now
            async with sem:
                rid = await push_one(client, limiter, token, crawler, target, fmt, queue_timeout)
                conn.execute(
                    "INSERT OR REPLACE INTO pushed_urls (url, rid, crawler, pushed_at) VALUES (?, ?, ?, ?)",
                    (target, rid, crawler, time.time()),
                )
                conn.commit()
                pushed_now += 1

        await asyncio.gather(*(worker(u) for u in pending))

    elapsed = max(time.monotonic() - t0, 1e-6)
    conn.close()
    print(f"Pushed {pushed_now} URLs in {elapsed:.2f}s ({pushed_now / elapsed:.2f} URLs/s)")


def load_env() -> None:
    for parent in [Path.cwd(), *Path.cwd().parents, Path(__file__).resolve().parents[1] / "final"]:
        env_path = parent / ".env"
        if env_path.exists():
            load_dotenv(env_path)
            return


def main() -> None:
    load_env()
    parser = argparse.ArgumentParser(description="Push URLs to a Storage-mode crawler.")
    parser.add_argument("--crawler", default=os.getenv("CRAWLER_NAME", "storage-duckdb-demo"))
    parser.add_argument("--db", type=Path, default=Path("step_state.sqlite"))
    parser.add_argument("--url-file", type=Path, default=None)
    parser.add_argument("--limit", type=int, default=5)
    parser.add_argument("--rate", type=float, default=30.0)
    parser.add_argument("--format", default="json", choices=["json", "html"])
    parser.add_argument("--queue-timeout", type=int, default=None)
    args = parser.parse_args()

    urls = (
        [line.strip() for line in args.url_file.read_text(encoding="utf-8").splitlines() if line.strip()]
        if args.url_file
        else DEFAULT_URLS
    )[: args.limit]
    asyncio.run(run_push(os.environ["CRAWLBASE_TOKEN"], args.crawler, urls, args.db, args.rate, args.format, args.queue_timeout))


if __name__ == "__main__":
    main()
