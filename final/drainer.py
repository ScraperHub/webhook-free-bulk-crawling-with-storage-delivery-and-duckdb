"""Crash-safe Crawlbase Cloud Storage drainer writing Hive-partitioned Parquet."""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from dataclasses import dataclass
from pathlib import Path

from checkpoint import CheckpointDB
from config import Settings
from parquet_sink import ParquetSink, list_drained_rids
from storage_client import CrawlbaseClient, ScrollExpiredError

logger = logging.getLogger("drainer")


@dataclass(frozen=True)
class DrainStats:
    batches_fetched: int
    rows_written: int
    deleted_count: int
    scroll_reopens: int
    elapsed_seconds: float


async def drain_storage(
    client: CrawlbaseClient,
    sink: ParquetSink,
    crawler_name: str,
    known_rids: set[str] | None = None,
    already_drained: set[str] | None = None,
    delete_mode: str = "two-phase",
    bulk_batch_size: int = 100,
    rids_limit: int = 10_000,
    scroll_delay: float = 1.1,
    poll_interval: float = 10.0,
    wait_timeout: float = 900.0,
    max_batches: int | None = None,
    once: bool = False,
) -> DrainStats:
    """Drain Cloud Storage via scroll + bulk fetch into Parquet files.

    When `delete_mode == "two-phase"` (default), items are fetched with
    `auto_delete=False`, flushed atomically to Parquet on disk, and only then
    deleted via `POST /storage/bulk_delete`. When `delete_mode == "auto"`,
    `auto_delete=True` is sent on `POST /storage/bulk` and Parquet is flushed
    immediately after each <=100-item batch.
    """
    if delete_mode not in ("two-phase", "auto"):
        raise ValueError("delete_mode must be 'two-phase' or 'auto'")

    drained_set = set(already_drained or ())
    t0 = time.monotonic()
    batches_fetched = 0
    rows_written = 0
    deleted_count = 0
    scroll_reopens = 0

    while True:
        scroll_id: str | None = None
        pass_found_new = 0

        while True:
            try:
                page_rids, next_scroll_id = await client.scroll_rids_page(
                    limit=rids_limit,
                    scroll_id=scroll_id,
                )
            except ScrollExpiredError as exc:
                scroll_reopens += 1
                logger.warning("%s; reopening scroll (count=%d)", exc, scroll_reopens)
                scroll_id = None
                await asyncio.sleep(scroll_delay)
                continue

            if not page_rids:
                break

            candidates = [
                rid
                for rid in page_rids
                if rid not in drained_set and (known_rids is None or rid in known_rids)
            ]

            for i in range(0, len(candidates), bulk_batch_size):
                chunk = candidates[i : i + bulk_batch_size]
                use_auto_delete = delete_mode == "auto"
                items = await client.bulk_fetch(chunk, auto_delete=use_auto_delete)
                if not items:
                    continue

                sink.add_items(items)
                sink.flush_all()

                persisted_rids = [it.rid for it in items]
                if delete_mode == "two-phase":
                    await client.bulk_delete(persisted_rids)

                drained_set.update(persisted_rids)
                batches_fetched += 1
                rows_written += len(items)
                deleted_count += len(persisted_rids)
                pass_found_new += len(items)

                logger.info(
                    "Batch %d: persisted %d items (total=%d, delete_mode=%s)",
                    batches_fetched,
                    len(items),
                    rows_written,
                    delete_mode,
                )

                if max_batches is not None and batches_fetched >= max_batches:
                    return DrainStats(
                        batches_fetched=batches_fetched,
                        rows_written=rows_written,
                        deleted_count=deleted_count,
                        scroll_reopens=scroll_reopens,
                        elapsed_seconds=time.monotonic() - t0,
                    )

            scroll_id = next_scroll_id
            if not scroll_id:
                break
            await asyncio.sleep(scroll_delay)

        sink.flush_all()
        waiting = await client.get_waiting_count(crawler_name)
        if known_rids is not None:
            pending_known = len(known_rids - drained_set)
            done = pending_known == 0 and waiting == 0
        else:
            total_count = await client.get_total_count()
            done = total_count == 0 and waiting == 0

        if done or once:
            break

        elapsed = time.monotonic() - t0
        if elapsed >= wait_timeout:
            logger.warning("Drain wait_timeout %.1fs reached; stopping.", wait_timeout)
            break

        if pass_found_new == 0:
            logger.info(
                "No ready items in pass (crawler waiting=%d); sleeping %.1fs",
                waiting,
                poll_interval,
            )
            await asyncio.sleep(poll_interval)

    return DrainStats(
        batches_fetched=batches_fetched,
        rows_written=rows_written,
        deleted_count=deleted_count,
        scroll_reopens=scroll_reopens,
        elapsed_seconds=time.monotonic() - t0,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Drain Crawlbase Cloud Storage into Parquet.")
    parser.add_argument("--crawler", type=str, default=None)
    parser.add_argument("--db", type=Path, default=None)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument(
        "--delete-mode",
        choices=["two-phase", "auto"],
        default="two-phase",
        help="two-phase writes Parquet before /storage/bulk_delete; auto uses auto_delete=true",
    )
    parser.add_argument(
        "--drain-all",
        action="store_true",
        help="Drain every RID in Cloud Storage instead of scoping to SQLite checkpointed RIDs.",
    )
    parser.add_argument("--rids-limit", type=int, default=10_000)
    parser.add_argument("--max-rows-per-file", type=int, default=5_000)
    parser.add_argument("--poll-interval", type=float, default=10.0)
    parser.add_argument("--wait-timeout", type=float, default=900.0)
    parser.add_argument("--max-batches", type=int, default=None)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--js", action="store_true")
    return parser.parse_args()


async def main_async(args: argparse.Namespace) -> DrainStats:
    settings = Settings.from_env(use_js=args.js)
    crawler = args.crawler or settings.crawler_name
    db_path = args.db or settings.sqlite_path
    out_dir = args.out_dir or settings.output_dir

    known_rids: set[str] | None = None
    if not args.drain_all and db_path.exists():
        db = CheckpointDB(db_path)
        known_rids = db.get_pushed_rids(crawler)
        db.close()

    already_drained = list_drained_rids(out_dir)
    sink = ParquetSink(out_dir=out_dir, max_rows_per_file=args.max_rows_per_file)

    async with CrawlbaseClient(token=settings.token) as client:
        stats = await drain_storage(
            client=client,
            sink=sink,
            crawler_name=crawler,
            known_rids=known_rids,
            already_drained=already_drained,
            delete_mode=args.delete_mode,
            bulk_batch_size=settings.bulk_batch_size,
            rids_limit=args.rids_limit,
            poll_interval=args.poll_interval,
            wait_timeout=args.wait_timeout,
            max_batches=args.max_batches,
            once=args.once,
        )
    logger.info("Drain finished: %s", stats)
    return stats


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
