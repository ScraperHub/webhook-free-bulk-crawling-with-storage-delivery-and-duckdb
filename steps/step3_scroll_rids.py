"""Step 3: Scroll GET /storage/rids with rate-limit backoff and scroll-expiry recovery."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import httpx
from dotenv import load_dotenv

BASE_URL = "https://api.crawlbase.com"


def load_env() -> None:
    for parent in [Path.cwd(), *Path.cwd().parents, Path(__file__).resolve().parents[1] / "final"]:
        env_path = parent / ".env"
        if env_path.exists():
            load_dotenv(env_path)
            return


def scroll_rids(token: str, limit: int = 1000, max_pages: int = 5, page_delay: float = 1.2) -> list[str]:
    seen: list[str] = []
    seen_set: set[str] = set()
    scroll_id: str | None = None
    pages = 0

    with httpx.Client(timeout=30.0) as client:
        while pages < max_pages:
            params: dict[str, str | int] = {"token": token}
            if scroll_id is None:
                params["limit"] = limit
                params["scroll"] = "true"
            else:
                params["scroll_id"] = scroll_id

            resp = client.get(f"{BASE_URL}/storage/rids", params=params)
            if resp.status_code == 429:
                # /storage/rids returns plain-text 429 on rapid polling.
                time.sleep(2.0)
                continue
            if resp.status_code in (400, 404, 500) or "scroll" in resp.text.lower() and resp.status_code >= 400:
                print(f"Scroll cursor invalid/expired (HTTP {resp.status_code}); reopening fresh scroll.")
                scroll_id = None
                time.sleep(1.0)
                continue

            resp.raise_for_status()
            payload = resp.json()
            batch = payload.get("rids", [])
            if not batch:
                break

            for rid in batch:
                if rid not in seen_set:
                    seen_set.add(rid)
                    seen.append(rid)

            pages += 1
            scroll_id = payload.get("scroll_id")
            if not scroll_id:
                break
            time.sleep(page_delay)

    return seen


def main() -> None:
    load_env()
    parser = argparse.ArgumentParser(description="List RIDs in Crawlbase Cloud Storage via scroll.")
    parser.add_argument("--limit", type=int, default=100, help="Page size up to 10000.")
    parser.add_argument("--max-pages", type=int, default=3)
    parser.add_argument("--out", type=Path, default=None, help="Optional file to save RIDs (one per line).")
    args = parser.parse_args()

    token = os.environ["CRAWLBASE_TOKEN"]
    with httpx.Client(timeout=30.0) as client:
        total = client.get(f"{BASE_URL}/storage/total_count", params={"token": token}).json()
    rids = scroll_rids(token, limit=args.limit, max_pages=args.max_pages)
    print(f"totalCount={total.get('totalCount')}, scrolled_rids={len(rids)}")
    if args.out:
        args.out.write_text("\n".join(rids) + ("\n" if rids else ""), encoding="utf-8")


if __name__ == "__main__":
    main()
