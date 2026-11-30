"""Atomic Hive-partitioned Parquet sink using PyArrow."""

from __future__ import annotations

import os
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from storage_client import DecodedItem

PARQUET_SCHEMA = pa.schema(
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


def _partition_date(stored_at: str | None) -> str:
    if stored_at and len(stored_at) >= 10:
        return stored_at[:10]
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _next_part_index(part_dir: Path) -> int:
    max_idx = -1
    for path in part_dir.glob("part-*.parquet"):
        stem = path.stem.removeprefix("part-")
        if stem.isdigit():
            max_idx = max(max_idx, int(stem))
    return max_idx + 1


class ParquetSink:
    """Buffers decoded crawl items by UTC date and writes atomic Parquet parts."""

    def __init__(self, out_dir: Path, max_rows_per_file: int = 5_000) -> None:
        self.out_dir = out_dir
        self.max_rows_per_file = max_rows_per_file
        self._buffers: dict[str, list[dict]] = defaultdict(list)

    def add_items(self, items: list[DecodedItem]) -> list[Path]:
        written: list[Path] = []
        for item in items:
            dt = _partition_date(item.stored_at)
            row = {
                "rid": item.rid,
                "url": item.url,
                "domain": urlparse(item.url).netloc,
                "stored_at": item.stored_at,
                "original_status": item.original_status,
                "cb_status": item.cb_status,
                "domain_complexity": item.domain_complexity,
                "body_len": len(item.body),
                "body": item.body,
            }
            self._buffers[dt].append(row)
            if len(self._buffers[dt]) >= self.max_rows_per_file:
                written.extend(self.flush_partition(dt))
        return written

    def flush_partition(self, dt: str) -> list[Path]:
        rows = self._buffers.get(dt)
        if not rows:
            return []
        part_dir = self.out_dir / f"dt={dt}"
        part_dir.mkdir(parents=True, exist_ok=True)
        idx = _next_part_index(part_dir)
        target = part_dir / f"part-{idx:05d}.parquet"
        tmp = part_dir / f".part-{idx:05d}.parquet.tmp"

        table = pa.Table.from_pylist(rows, schema=PARQUET_SCHEMA)
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, target)
        self._buffers[dt] = []
        return [target]

    def flush_all(self) -> list[Path]:
        written: list[Path] = []
        for dt in list(self._buffers.keys()):
            written.extend(self.flush_partition(dt))
        return written


def list_drained_rids(out_dir: Path) -> set[str]:
    """Return every RID already committed to Parquet files in out_dir."""
    if not out_dir.exists() or not any(out_dir.rglob("*.parquet")):
        return set()
    glob_expr = str(out_dir / "**" / "*.parquet").replace("\\", "/")
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"SELECT DISTINCT rid FROM read_parquet('{glob_expr}', hive_partitioning=true)"
        ).fetchall()
    finally:
        con.close()
    return {str(row[0]) for row in rows}
