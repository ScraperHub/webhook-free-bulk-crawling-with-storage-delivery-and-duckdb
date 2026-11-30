"""Execute DuckDB analytics queries over Hive-partitioned Parquet and SQLite state."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb
import polars as pl

from config import Settings
from verify import load_pushed_arrow


def split_sql_statements(sql_text: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("--") and not current:
            continue
        current.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(current).strip().rstrip(";").strip()
            if stmt:
                statements.append(stmt)
            current = []
    tail = "\n".join(current).strip().rstrip(";").strip()
    if tail:
        statements.append(tail)
    return statements


def run_analysis(db_path: Path, out_dir: Path, sql_file: Path, crawler: str | None = None) -> None:
    pushed_table = load_pushed_arrow(db_path, crawler=crawler)
    glob_expr = str(out_dir / "**" / "*.parquet").replace("\\", "/")

    con = duckdb.connect()
    try:
        con.register("pushed", pushed_table)
        con.execute(
            f"CREATE VIEW drained AS SELECT * FROM read_parquet('{glob_expr}', hive_partitioning=true)"
        )
        statements = split_sql_statements(sql_file.read_text(encoding="utf-8"))
        titles = [
            "Per-domain crawl volume and body size summary",
            "Target HTTP status vs Crawlbase status distribution",
            "Pushed vs drained completeness check",
            "Partition and domain complexity tier summary",
        ]
        for idx, stmt in enumerate(statements):
            title = titles[idx] if idx < len(titles) else f"Query {idx + 1}"
            print(f"\n=== {title} ===")
            print(con.sql(stmt))

        # Light Polars summary directly over DuckDB Arrow result.
        arrow_df = con.sql(
            "SELECT domain, original_status, body_len FROM drained"
        ).to_arrow_table()
        df = pl.from_arrow(arrow_df)
        print("\n=== Polars median body length by domain ===")
        print(
            df.group_by("domain")
            .agg(
                pl.len().alias("pages"),
                pl.col("body_len").median().alias("median_body_chars"),
            )
            .sort("pages", descending=True)
        )
    finally:
        con.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run DuckDB analytics over drained Parquet files.")
    parser.add_argument("--db", type=Path, default=None)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--sql", type=Path, default=Path(__file__).with_name("queries.sql"))
    parser.add_argument("--crawler", type=str, default=None)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    settings = Settings.from_env()
    run_analysis(
        db_path=args.db or settings.sqlite_path,
        out_dir=args.out_dir or settings.output_dir,
        sql_file=args.sql,
        crawler=args.crawler or settings.crawler_name,
    )


if __name__ == "__main__":
    main()
