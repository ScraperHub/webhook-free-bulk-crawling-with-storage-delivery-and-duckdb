from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path

import httpx

from checkpoint import CheckpointDB
from analyze import run_analysis
from conftest import encode_body
from drainer import drain_storage
from parquet_sink import ParquetSink
from storage_client import CrawlbaseClient


def test_drainer_auto_delete_mode_and_analyze(tmp_path: Path, capsys) -> None:
    out_dir = tmp_path / "out"
    db_path = tmp_path / "state.sqlite"
    db = CheckpointDB(db_path)
    db.record_push("https://example.com/1", "r1", "demo")
    db.record_push("https://books.toscrape.com/2", "r2", "demo")
    db.close()

    stored = {"r1", "r2"}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/storage/rids":
            return httpx.Response(200, json={"rids": sorted(stored), "scroll_id": None})
        if path == "/storage/bulk":
            payload = json.loads(request.content.decode("utf-8"))
            assert payload["auto_delete"] is True
            items = []
            for rid in payload["rids"]:
                if rid in stored:
                    stored.remove(rid)
                    items.append(
                        {
                            "rid": rid,
                            "url": "https://example.com/1" if rid == "r1" else "https://books.toscrape.com/2",
                            "stored_at": "2026-11-30T06:00:00+00:00",
                            "original_status": 200,
                            "pc_status": 200,
                            "body": encode_body("<html>ok</html>"),
                        }
                    )
            return httpx.Response(200, json=items)
        if path == "/crawler/tok/stats":
            return httpx.Response(200, json={"crawlers": [{"name": "demo", "waiting": 0}]})
        return httpx.Response(404)

    async def run():
        sink = ParquetSink(out_dir)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            async with CrawlbaseClient(token="tok", client=http, base_backoff=0.01) as client:
                return await drain_storage(
                    client=client,
                    sink=sink,
                    crawler_name="demo",
                    known_rids={"r1", "r2"},
                    delete_mode="auto",
                    scroll_delay=0.0,
                    poll_interval=0.01,
                    wait_timeout=2.0,
                )

    stats = asyncio.run(run())
    assert stats.rows_written == 2
    assert stats.deleted_count == 2
    assert stored == set()

    sql_path = Path(__file__).resolve().parents[1] / "queries.sql"
    run_analysis(db_path=db_path, out_dir=out_dir, sql_file=sql_path, crawler="demo")
    captured = capsys.readouterr().out
    assert "books.toscrape.com" in captured
    assert "coverage_pct" in captured


def test_step_scripts_cli_help() -> None:
    steps_dir = Path(__file__).resolve().parents[2] / "steps"
    for script in sorted(steps_dir.glob("step*.py")):
        proc = subprocess.run(
            [sys.executable, str(script), "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"{script.name} --help failed: {proc.stderr}"
