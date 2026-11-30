"""Step 6: Reconcile SQLite pushed URLs against Parquet output in DuckDB and optionally re-push gaps."""

from __future__ import annotations

import argparse
import asyncio
import os
import sqlite3
from pathlib import Path

import duckdb
import pyarrow as pa
from dotenv import load_dotenv

from step2_push_urls import run_push


def load_env() -> None:
    for parent in [Path.cwd(), *Path.cwd().parents, Path(__file__).resolve().parents[1] / "final"]:
        env_path = parent / ".env"
        if env_path.exists():
            load_dotenv(env_path)
            return


def find_missing_urls(db_path: Path, out_dir: Path) -> list[tuple[str, str]]:
    conn_sql = sqlite3.connect(db_path)
    rows = conn_sql.execute("SELECT url, rid, crawler FROM pushed_urls").fetchall()
    conn_sql.close()

    pushed_table = pa.table(
        {
            "url": [r[0] for r in rows],
            "rid": [r[1] for r in rows],
            "crawler": [r[2] for r in rows],
        }
    )

    parquet_files = list(out_dir.rglob("*.parquet"))
    if not parquet_files:
        return [(r[0], r[1]) for r in rows]

    db = duckdb.connect()
    db.register("pushed", pushed_table)
    glob_expr = str(out_dir / "**" / "*.parquet").replace("\\", "/")
    missing = db.execute(
        f"""
        SELECT p.url, p.rid
        FROM pushed p
        LEFT JOIN read_parquet('{glob_expr}', hive_partitioning=true) d
          ON p.rid = d.rid
        WHERE d.rid IS NULL
        ORDER BY p.url
        """
    ).fetchall()
    db.close()
    return [(r[0], r[1]) for r in missing]


def main() -> None:
    load_env()
    parser = argparse.ArgumentParser(description="Find and optionally re-push missing RIDs.")
    parser.add_argument("--db", type=Path, default=Path("step_state.sqlite"))
    parser.add_argument("--out-dir", type=Path, default=Path("out"))
    parser.add_argument("--crawler", default=os.getenv("CRAWLER_NAME", "storage-duckdb-demo"))
    parser.add_argument("--repush", action="store_true")
    args = parser.parse_args()

    missing = find_missing_urls(args.db, args.out_dir)
    print(f"Missing URLs count: {len(missing)}")
    for url, rid in missing[:10]:
        print(f"  MISSING: {rid} -> {url}")

    if args.repush and missing:
        conn = sqlite3.connect(args.db)
        conn.executemany("DELETE FROM pushed_urls WHERE rid = ?", [(rid,) for _, rid in missing])
        conn.commit()
        conn.close()
        asyncio.run(
            run_push(
                os.environ["CRAWLBASE_TOKEN"],
                args.crawler,
                [u for u, _ in missing],
                args.db,
                rate=30.0,
                fmt="json",
                queue_timeout=None,
            )
        )


if __name__ == "__main__":
    main()
