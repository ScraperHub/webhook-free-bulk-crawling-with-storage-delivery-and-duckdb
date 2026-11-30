from __future__ import annotations

import asyncio
from pathlib import Path

import duckdb
import httpx

from checkpoint import CheckpointDB
from config import Settings
from parquet_sink import ParquetSink, list_drained_rids
from storage_client import DecodedItem
from verify import check_completeness, repush_missing


def test_parquet_hive_partitioning_and_gap_detection(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    db_path = tmp_path / "state.sqlite"

    db = CheckpointDB(db_path)
    db.record_push("https://books.toscrape.com/1", "rid-1", "demo")
    db.record_push("https://books.toscrape.com/2", "rid-2", "demo")
    db.record_push("https://example.com/missing", "rid-3", "demo")
    db.close()

    sink = ParquetSink(out_dir, max_rows_per_file=100)
    sink.add_items(
        [
            DecodedItem(
                rid="rid-1",
                url="https://books.toscrape.com/1",
                stored_at="2026-11-29T12:00:00+00:00",
                original_status=200,
                cb_status=200,
                domain_complexity="standard",
                body="<html>book 1</html>",
            ),
            DecodedItem(
                rid="rid-2",
                url="https://books.toscrape.com/2",
                stored_at="2026-11-30T08:00:00+00:00",
                original_status=404,
                cb_status=200,
                domain_complexity="standard",
                body="<html>not found</html>",
            ),
        ]
    )
    written = sink.flush_all()
    assert len(written) == 2
    assert (out_dir / "dt=2026-11-29" / "part-00000.parquet").exists()
    assert (out_dir / "dt=2026-11-30" / "part-00000.parquet").exists()
    assert list_drained_rids(out_dir) == {"rid-1", "rid-2"}

    # Verify DuckDB reads hive partitions and body_len accurately.
    con = duckdb.connect()
    glob_expr = str(out_dir / "**" / "*.parquet").replace("\\", "/")
    rows = con.execute(
        f"SELECT dt::VARCHAR, COUNT(*) FROM read_parquet('{glob_expr}', hive_partitioning=true) GROUP BY dt ORDER BY dt"
    ).fetchall()
    con.close()
    assert rows == [("2026-11-29", 1), ("2026-11-30", 1)]

    report = check_completeness(db_path, out_dir, crawler="demo")
    assert report.pushed_count == 3
    assert report.drained_count == 2
    assert report.missing == [("https://example.com/missing", "rid-3")]


def test_repush_missing_replaces_stale_rid(tmp_path: Path, monkeypatch) -> None:
    out_dir = tmp_path / "out"
    db_path = tmp_path / "state.sqlite"
    db = CheckpointDB(db_path)
    db.record_push("https://example.com/ok", "rid-ok", "demo")
    db.record_push("https://example.com/lost", "rid-lost", "demo")
    db.close()

    sink = ParquetSink(out_dir)
    sink.add_items(
        [
            DecodedItem(
                rid="rid-ok",
                url="https://example.com/ok",
                stored_at="2026-11-30T08:00:00+00:00",
                original_status=200,
                cb_status=200,
                domain_complexity="standard",
                body="ok",
            )
        ]
    )
    sink.flush_all()

    pushed_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/crawler/tok":
            return httpx.Response(201, json={"name": "demo"})
        if path == "/crawler/tok/demo":
            return httpx.Response(200, json={"name": "demo", "status": "active"})
        if path == "/crawler/tok/stats":
            return httpx.Response(200, json={"crawlers": [{"name": "demo", "waiting": 0}]})
        if path == "/":
            u = request.url.params["url"]
            pushed_urls.append(u)
            return httpx.Response(200, json={"rid": "rid-repush-1"})
        return httpx.Response(404)

    from storage_client import CrawlbaseClient

    orig_init = CrawlbaseClient.__init__

    def patched_init(self, *args, **kwargs):
        kwargs["client"] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        orig_init(self, *args, **kwargs)

    monkeypatch.setattr(CrawlbaseClient, "__init__", patched_init)
    settings = Settings(token="tok", js_token=None, crawler_name="demo")
    count = asyncio.run(repush_missing(db_path, out_dir, "demo", settings))
    assert count == 1
    assert pushed_urls == ["https://example.com/lost"]

    db2 = CheckpointDB(db_path)
    rids = {r.url: r.rid for r in db2.fetch_all("demo")}
    db2.close()
    assert rids["https://example.com/lost"] == "rid-repush-1"
