"""Step 4: Batch up to 100 RIDs into POST /storage/bulk and decode base64+gzip bodies."""

from __future__ import annotations

import argparse
import base64
import gzip
import json
import os
import sqlite3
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


def decode_item(item: dict) -> dict:
    raw_b64 = item.get("body", "")
    raw_bytes = base64.b64decode(raw_b64) if raw_b64 else b""
    if raw_bytes[:2] == b"\x1f\x8b":
        raw_bytes = gzip.decompress(raw_bytes)
    text = raw_bytes.decode("utf-8", errors="replace")

    # Live POST /storage/bulk returns pc_status; docs show cb_status.
    cb_status = item.get("cb_status") if "cb_status" in item else item.get("pc_status")
    domain_complexity = None
    cb_headers = str(item.get("callback_headers") or "")
    for part in cb_headers.split("|"):
        if part.lower().startswith("x-domain-complexity:"):
            domain_complexity = part.split(":", 1)[1].strip()

    # If pushed with format=json, Storage stores the JSON envelope inside body.
    if text.lstrip().startswith("{") and '"body"' in text and '"original_status"' in text:
        try:
            inner = json.loads(text)
            if isinstance(inner, dict) and "body" in inner:
                domain_complexity = inner.get("domain_complexity") or domain_complexity
                text = str(inner["body"])
        except json.JSONDecodeError:
            pass

    return {
        "rid": item["rid"],
        "url": item["url"],
        "stored_at": item.get("stored_at"),
        "original_status": item.get("original_status"),
        "cb_status": cb_status,
        "domain_complexity": domain_complexity,
        "body": text,
    }


def fetch_bulk(token: str, rids: list[str], auto_delete: bool = False) -> list[dict]:
    records: list[dict] = []
    with httpx.Client(timeout=60.0) as client:
        for i in range(0, len(rids), 100):
            batch = rids[i : i + 100]
            resp = client.post(
                f"{BASE_URL}/storage/bulk",
                params={"token": token},
                json={"rids": batch, "auto_delete": auto_delete},
            )
            resp.raise_for_status()
            for item in resp.json():
                records.append(decode_item(item))
    return records


def main() -> None:
    load_env()
    parser = argparse.ArgumentParser(description="Bulk-fetch and decode stored pages by RID.")
    parser.add_argument("--db", type=Path, default=Path("step_state.sqlite"))
    parser.add_argument("--out", type=Path, default=Path("step_decoded.jsonl"))
    parser.add_argument("--auto-delete", action="store_true", help="Set auto_delete=true on POST /storage/bulk.")
    args = parser.parse_args()

    conn = sqlite3.connect(args.db)
    rids = [row[0] for row in conn.execute("SELECT rid FROM pushed_urls")]
    conn.close()

    records = fetch_bulk(os.environ["CRAWLBASE_TOKEN"], rids, auto_delete=args.auto_delete)
    with args.out.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")
    print(f"Requested {len(rids)} RIDs, fetched and decoded {len(records)} items -> {args.out}")


if __name__ == "__main__":
    main()
