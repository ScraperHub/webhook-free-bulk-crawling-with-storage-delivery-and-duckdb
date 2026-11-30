# Crawlbase Storage + DuckDB Pipeline (`code/final`)

Production-minded Python implementation for bulk crawling without webhooks using Crawlbase Enterprise Crawler in Cloud Storage delivery mode, Hive-partitioned Parquet output, SQLite push checkpointing, and DuckDB analytics.

## Modules

- `config.py`: Loads settings from `.env` and validates Crawlbase limits (`<= 30 URLs/s`, `<= 100` RIDs/bulk, `<= 10,000` RIDs/scroll page, `<= 100,000` queue cap).
- `rate_limiter.py`: `AsyncTokenBucket` starting empty so no 1-second window exceeds 30 requests/s.
- `checkpoint.py`: WAL-mode SQLite store (`pushed_urls`) mapping `url -> rid` for crash-resumable pushes.
- `storage_client.py`: Async `httpx` client for `/crawler/...`, `/`, `/storage/total_count`, `/storage/rids`, `/storage/bulk`, and `/storage/bulk_delete`, handling `pc_status` vs `cb_status`, `format=json` unwrapping, scroll expiry, and 429/5xx backoff.
- `parquet_sink.py`: Atomic `.tmp` write + `os.replace` into `dt=YYYY-MM-DD/part-NNNNN.parquet`.
- `pusher.py`: Resumable wave-paced pusher respecting the per-crawler queue cap.
- `drainer.py`: Scroll + bulk-100 drainer supporting `two-phase` (Parquet committed before `bulk_delete`) and `auto` (`auto_delete=true`) modes.
- `verify.py`: DuckDB reconciliation comparing SQLite `pushed_urls` against drained Parquet, with `--repush` for missing URLs.
- `queries.sql` & `analyze.py`: Analytical DuckDB queries + Polars summary.

## Quickstart

```bash
cp .env.example .env
# Edit .env and fill in CRAWLBASE_TOKEN (and CRAWLBASE_JS_TOKEN if using --js)

python pusher.py --url-file urls_sample.txt --crawler storage-duckdb-demo
python drainer.py --crawler storage-duckdb-demo
python verify.py --crawler storage-duckdb-demo
python analyze.py --crawler storage-duckdb-demo
```

Pass `--limit N` to `pusher.py` to test smaller slices, or pass your own 100k-line URL file to scale up.

## Tests

```bash
python -m pytest -v
```
