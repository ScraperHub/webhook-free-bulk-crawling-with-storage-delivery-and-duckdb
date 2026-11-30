"""Configuration loader for the Crawlbase Storage + DuckDB pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


def find_and_load_env(start_dir: Path | None = None) -> Path | None:
    """Walk up from start_dir (or cwd) and module directory to load .env if present."""
    candidates: list[Path] = []
    base = start_dir or Path.cwd()
    candidates.extend([base, *base.parents])
    here = Path(__file__).resolve().parent
    candidates.extend([here, *here.parents])
    for folder in candidates:
        env_file = folder / ".env"
        if env_file.exists():
            load_dotenv(env_file, override=False)
            return env_file
    return None


@dataclass(frozen=True)
class Settings:
    token: str
    js_token: str | None
    crawler_name: str
    push_rate_per_sec: float = 30.0
    queue_cap: int = 100_000
    wave_size: int = 10_000
    bulk_batch_size: int = 100
    rids_page_limit: int = 10_000
    output_dir: Path = Path("out")
    sqlite_path: Path = Path("crawl_state.sqlite")
    base_url: str = "https://api.crawlbase.com"

    def __post_init__(self) -> None:
        if not self.token:
            raise ValueError("CRAWLBASE_TOKEN must be set")
        if not 0 < self.push_rate_per_sec <= 30.0:
            raise ValueError("push_rate_per_sec must be in (0, 30]")
        if not 1 <= self.bulk_batch_size <= 100:
            raise ValueError("bulk_batch_size must be in [1, 100]")
        if not 1 <= self.rids_page_limit <= 10_000:
            raise ValueError("rids_page_limit must be in [1, 10000]")
        if not 1 <= self.queue_cap <= 100_000:
            raise ValueError("queue_cap must be in [1, 100000]")

    @classmethod
    def from_env(cls, use_js: bool = False) -> "Settings":
        find_and_load_env()
        normal = os.getenv("CRAWLBASE_TOKEN", "").strip()
        js = os.getenv("CRAWLBASE_JS_TOKEN", "").strip() or None
        active = js if use_js else normal
        if not active:
            var_name = "CRAWLBASE_JS_TOKEN" if use_js else "CRAWLBASE_TOKEN"
            raise RuntimeError(f"Missing required environment variable: {var_name}")
        return cls(
            token=active,
            js_token=js,
            crawler_name=os.getenv("CRAWLER_NAME", "storage-duckdb-demo").strip(),
            push_rate_per_sec=float(os.getenv("PUSH_RATE_PER_SEC", "30")),
            queue_cap=int(os.getenv("QUEUE_CAP", "100000")),
            output_dir=Path(os.getenv("OUTPUT_DIR", "out")),
            sqlite_path=Path(os.getenv("SQLITE_PATH", "crawl_state.sqlite")),
        )
