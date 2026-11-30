"""Verify completeness between SQLite pushed URLs and Parquet output via DuckDB."""

from __future__ import annotations

import argparse
import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow as pa

from checkpoint import CheckpointDB
from config import Settings
from pusher import push_waves
from rate_limiter import AsyncTokenBucket
from storage_client import CrawlbaseClient

logger = logging.getLogger("verify")


@dataclass(frozen=True)
class CompletenessReport:
    pushed_count: int
    drained_count: int
    missing: list[tuple[str, str]]  # (url, rid)


def load_pushed_arrow(db_path: Path, crawler: str | None = None) -> pa.Table:
    db = CheckpointDB(db_path)
    try:
        rows = db.fetch_all(crawler=crawler)
    finally:
        db.close()
    return pa.table(
        {
            "url": pa.array([r.url for r in rows], type=pa.string()),
            "rid": pa.array([r.rid for r in rows], type=pa.string()),
            "crawler": pa.array([r.crawler for r in rows], type=pa.string()),
            "wave": pa.array([r.wave for r in rows], type=pa.int64()),
            "fmt": pa.array([r.fmt for r in rows], type=pa.string()),
            "pushed_at": pa.array([r.pushed_at for r in rows], type=pa.float64()),
        }
    )


def check_completeness(db_path: Path, out_dir: Path, crawler: str | None = None) -> CompletenessReport:
    pushed_table = load_pushed_arrow(db_path, crawler=crawler)
    pushed_count = pushed_table.num_rows

    if not out_dir.exists() or not any(out_dir.rglob("*.parquet")):
        urls = pushed_table.column("url").to_pylist()
        rids = pushed_table.column("rid").to_pylist()
        return CompletenessReport(
            pushed_count=pushed_count,
            drained_count=0,
            missing=list(zip(urls, rids)),
        )

    glob_expr = str(out_dir / "**" / "*.parquet").replace("\\", "/")
    con = duckdb.connect()
    try:
        con.register("pushed", pushed_table)
        con.execute(
            f"CREATE VIEW drained AS SELECT * FROM read_parquet('{glob_expr}', hive_partitioning=true)"
        )
        drained_count = int(
            con.execute("SELECT COUNT(DISTINCT rid) FROM drained").fetchone()[0]
        )
        missing_rows = con.execute(
            """
            SELECT p.url, p.rid
            FROM pushed p
            LEFT JOIN drained d ON p.rid = d.rid
            WHERE d.rid IS NULL
            ORDER BY p.url
            """
        ).fetchall()
    finally:
        con.close()

    return CompletenessReport(
        pushed_count=pushed_count,
        drained_count=drained_count,
        missing=[(str(u), str(r)) for u, r in missing_rows],
    )


async def repush_missing(
    db_path: Path,
    out_dir: Path,
    crawler: str,
    settings: Settings,
    fmt: str = "json",
) -> int:
    report = check_completeness(db_path, out_dir, crawler=crawler)
    if not report.missing:
        logger.info("No missing RIDs to re-push.")
        return 0

    db = CheckpointDB(db_path)
    db.delete_by_rids([rid for _, rid in report.missing])
    urls = [url for url, _ in report.missing]
    limiter = AsyncTokenBucket(rate=settings.push_rate_per_sec, capacity=1.0)
    try:
        async with CrawlbaseClient(token=settings.token, limiter=limiter) as client:
            return await push_waves(
                client=client,
                db=db,
                urls=urls,
                crawler_name=crawler,
                fmt=fmt,
                queue_cap=settings.queue_cap,
            )
    finally:
        db.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Verify SQLite pushed vs Parquet drained via DuckDB.")
    parser.add_argument("--db", type=Path, default=None)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--crawler", type=str, default=None)
    parser.add_argument("--repush", action="store_true")
    parser.add_argument("--format", dest="fmt", default="json", choices=["json", "html"])
    parser.add_argument("--js", action="store_true")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    args = parse_args()
    settings = Settings.from_env(use_js=args.js)
    crawler = args.crawler or settings.crawler_name
    db_path = args.db or settings.sqlite_path
    out_dir = args.out_dir or settings.output_dir

    report = check_completeness(db_path, out_dir, crawler=crawler)
    print(
        f"pushed={report.pushed_count} drained={report.drained_count} missing={len(report.missing)}"
    )
    for url, rid in report.missing[:20]:
        print(f"  MISSING {rid} -> {url}")

    if args.repush and report.missing:
        count = asyncio.run(repush_missing(db_path, out_dir, crawler, settings, fmt=args.fmt))
        print(f"Re-pushed {count} missing URLs.")


if __name__ == "__main__":
    main()
