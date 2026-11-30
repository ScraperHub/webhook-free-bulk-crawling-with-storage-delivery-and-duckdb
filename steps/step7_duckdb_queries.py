"""Step 7: Run analytical DuckDB queries over partitioned Parquet and SQLite checkpoint."""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import duckdb
import pyarrow as pa


def run_queries(db_path: Path, out_dir: Path) -> None:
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

    glob_expr = str(out_dir / "**" / "*.parquet").replace("\\", "/")
    con = duckdb.connect()
    con.register("pushed", pushed_table)
    con.execute(f"CREATE VIEW drained AS SELECT * FROM read_parquet('{glob_expr}', hive_partitioning=true)")

    print("=== Per-domain counts and average body length ===")
    print(
        con.sql(
            """
            SELECT domain,
                   COUNT(*) AS pages,
                   ROUND(AVG(body_len), 1) AS avg_body_chars,
                   MIN(body_len) AS min_body_chars,
                   MAX(body_len) AS max_body_chars
            FROM drained
            GROUP BY domain
            ORDER BY pages DESC
            """
        )
    )

    print("=== Status code distribution ===")
    print(
        con.sql(
            """
            SELECT original_status, cb_status, COUNT(*) AS pages
            FROM drained
            GROUP BY original_status, cb_status
            ORDER BY pages DESC
            """
        )
    )

    print("=== Pushed vs drained completeness ===")
    print(
        con.sql(
            """
            SELECT
                COUNT(DISTINCT p.rid) AS pushed_rids,
                COUNT(DISTINCT d.rid) AS drained_rids,
                COUNT(DISTINCT p.rid) - COUNT(DISTINCT d.rid) AS missing_rids
            FROM pushed p
            LEFT JOIN drained d ON p.rid = d.rid
            """
        )
    )
    con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Query drained Parquet output with DuckDB.")
    parser.add_argument("--db", type=Path, default=Path("step_state.sqlite"))
    parser.add_argument("--out-dir", type=Path, default=Path("out"))
    args = parser.parse_args()
    run_queries(args.db, args.out_dir)


if __name__ == "__main__":
    main()
