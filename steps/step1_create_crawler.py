"""Step 1: Create (or inspect) a Crawlbase Crawler in Cloud Storage delivery mode."""

from __future__ import annotations

import argparse
import json
import os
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


def create_or_get_storage_crawler(token: str, name: str) -> dict:
    with httpx.Client(timeout=30.0) as client:
        # Omit callback_url to create a crawler in Cloud Storage delivery mode.
        resp = client.post(f"{BASE_URL}/crawler/{token}", json={"name": name})
        if resp.status_code in (200, 201):
            created = resp.json()
            action = "created"
        elif resp.status_code == 422:
            created = resp.json()
            action = "already_exists"
        else:
            resp.raise_for_status()
            created = resp.json()
            action = "created"

        details = client.get(f"{BASE_URL}/crawler/{token}/{name}")
        details.raise_for_status()
        stats = client.get(f"{BASE_URL}/crawler/{token}/stats")
        stats.raise_for_status()
        return {
            "action": action,
            "create_response": created,
            "crawler": details.json(),
            "queue_stats": [
                c for c in stats.json().get("crawlers", []) if c.get("name") == name
            ],
        }


def main() -> None:
    load_env()
    parser = argparse.ArgumentParser(description="Create a Storage-mode Crawlbase crawler.")
    parser.add_argument("--name", default=os.getenv("CRAWLER_NAME", "storage-duckdb-demo"))
    parser.add_argument("--js", action="store_true", help="Use CRAWLBASE_JS_TOKEN instead of Normal token.")
    args = parser.parse_args()

    env_var = "CRAWLBASE_JS_TOKEN" if args.js else "CRAWLBASE_TOKEN"
    token = os.environ[env_var]
    result = create_or_get_storage_crawler(token, args.name)
    # Redact internal webhook suffix before printing.
    for section in ("crawler", "create_response"):
        obj = dict(result[section])
        if "callback_url" in obj and "/webhooks/" in str(obj["callback_url"]):
            prefix, _, _ = str(obj["callback_url"]).partition("/webhooks/")
            obj["callback_url"] = f"{prefix}/webhooks/<storage-managed>"
        result[section] = obj
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
