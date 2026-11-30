# Webhook-Free Bulk Crawling with Crawlbase Storage Delivery and DuckDB

Companion code for the blog post *Webhook-Free Bulk Crawling with Crawlbase Storage Delivery and DuckDB*.

## Repository Layout

```text
code/
  README.md                 this file
  LICENSE                   MIT license
  steps/                    small standalone scripts quoted in the blog
    step1_create_crawler.py
    step2_push_urls.py
    step3_scroll_rids.py
    step4_bulk_fetch_decode.py
    step5_write_parquet.py
    step6_verify_gaps.py
    step7_duckdb_queries.py
  final/                    production-minded pipeline and pytest suite
    .env.example
    requirements.txt
    config.py
    rate_limiter.py
    checkpoint.py
    storage_client.py
    parquet_sink.py
    pusher.py
    drainer.py
    verify.py
    queries.sql
    analyze.py
    urls_sample.txt
    tests/
```

## Setup

Python 3.11+ is required (tested on Python 3.13). From `code/`:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r final/requirements.txt

cp final/.env.example final/.env
# Edit final/.env and add your Crawlbase tokens
```

`.env`, `out/`, `*.sqlite`, `*.parquet`, and `*.jsonl` are git-ignored. Never commit credentials.

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `CRAWLBASE_TOKEN` | (required) | Normal (TCP) Crawlbase token |
| `CRAWLBASE_JS_TOKEN` | optional | JavaScript token (used when passing `--js`) |
| `CRAWLER_NAME` | `storage-duckdb-demo` | Storage-mode crawler queue name |
| `PUSH_RATE_PER_SEC` | `30` | Async token bucket ceiling (`<= 30`) |
| `QUEUE_CAP` | `100000` | Max queued URLs per crawler before pausing waves |
| `OUTPUT_DIR` | `out` | Root directory for `dt=YYYY-MM-DD/` Parquet partitions |
| `SQLITE_PATH` | `crawl_state.sqlite` | SQLite checkpoint database path |

## Running the Step Scripts

Run from `code/` with the virtual environment active:

```bash
python steps/step1_create_crawler.py --name storage-duckdb-demo
python steps/step2_push_urls.py --crawler storage-duckdb-demo --db out/step_state.sqlite --limit 5
python steps/step3_scroll_rids.py --limit 100 --max-pages 3
python steps/step4_bulk_fetch_decode.py --db out/step_state.sqlite --out out/step_decoded.jsonl --auto-delete
python steps/step5_write_parquet.py --input out/step_decoded.jsonl --out-dir out/step_parquet
python steps/step6_verify_gaps.py --db out/step_state.sqlite --out-dir out/step_parquet --crawler storage-duckdb-demo
python steps/step7_duckdb_queries.py --db out/step_state.sqlite --out-dir out/step_parquet
```

## Running the Final Pipeline

From `code/final/`:

```bash
python pusher.py --url-file urls_sample.txt --crawler storage-duckdb-demo
python drainer.py --crawler storage-duckdb-demo
python verify.py --crawler storage-duckdb-demo
python analyze.py --crawler storage-duckdb-demo
```

By default `drainer.py` filters scrolled RIDs against your local SQLite checkpoint (`--only-known-rids` behavior) and uses `--delete-mode two-phase` (writes Parquet atomically before calling `/storage/bulk_delete`). Pass `--drain-all` on a dedicated token to drain every item in Cloud Storage, or `--delete-mode auto` to use `POST /storage/bulk` with `auto_delete=true`.

## Running Tests

Unit tests use `httpx.MockTransport` and `respx` and require zero network access or Crawlbase credits:

```bash
cd final
python -m pytest -v
```
