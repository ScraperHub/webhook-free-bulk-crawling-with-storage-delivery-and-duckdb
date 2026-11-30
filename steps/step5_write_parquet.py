"""Step 5: Write decoded crawl records to Hive-partitioned Parquet (dt=YYYY-MM-DD/part-N.parquet)."""

from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA = pa.schema(
    [
        ("rid", pa.string()),
        ("url", pa.string()),
        ("domain", pa.string()),
        ("stored_at", pa.string()),
        ("original_status", pa.int64()),
        ("cb_status", pa.int64()),
        ("domain_complexity", pa.string()),
        ("body_len", pa.int64()),
        ("body", pa.string()),
    ]
)


def write_hive_parquet(records: list[dict], out_dir: Path) -> list[Path]:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for rec in records:
        stored_at = str(rec.get("stored_at") or "")
        dt = stored_at[:10] if len(stored_at) >= 10 else datetime.now(timezone.utc).strftime("%Y-%m-%d")
        body = str(rec.get("body") or "")
        grouped[dt].append(
            {
                "rid": rec["rid"],
                "url": rec["url"],
                "domain": urlparse(rec["url"]).netloc,
                "stored_at": stored_at,
                "original_status": rec.get("original_status"),
                "cb_status": rec.get("cb_status"),
                "domain_complexity": rec.get("domain_complexity"),
                "body_len": len(body),
                "body": body,
            }
        )

    written: list[Path] = []
    for dt, rows in grouped.items():
        part_dir = out_dir / f"dt={dt}"
        part_dir.mkdir(parents=True, exist_ok=True)
        existing = sorted(part_dir.glob("part-*.parquet"))
        next_idx = len(existing)
        target = part_dir / f"part-{next_idx:05d}.parquet"
        tmp = part_dir / f".part-{next_idx:05d}.parquet.tmp"

        table = pa.Table.from_pylist(rows, schema=SCHEMA)
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, target)
        written.append(target)
    return written


def main() -> None:
    parser = argparse.ArgumentParser(description="Write decoded JSONL records to partitioned Parquet.")
    parser.add_argument("--input", type=Path, default=Path("step_decoded.jsonl"))
    parser.add_argument("--out-dir", type=Path, default=Path("out"))
    args = parser.parse_args()

    records = [
        json.loads(line)
        for line in args.input.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    files = write_hive_parquet(records, args.out_dir)
    print(f"Wrote {len(records)} rows across {len(files)} Parquet file(s): {[str(f) for f in files]}")


if __name__ == "__main__":
    main()
