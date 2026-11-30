"""SQLite checkpoint store for resumable Crawlbase Crawler pushes."""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PushedRecord:
    url: str
    rid: str
    crawler: str
    wave: int
    fmt: str
    pushed_at: float


class CheckpointDB:
    """Thread-safe / crash-resilient WAL SQLite store mapping url -> rid."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pushed_urls (
                url TEXT PRIMARY KEY,
                rid TEXT NOT NULL,
                crawler TEXT NOT NULL,
                wave INTEGER NOT NULL DEFAULT 0,
                fmt TEXT NOT NULL DEFAULT 'json',
                pushed_at REAL NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pushed_crawler ON pushed_urls (crawler)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pushed_rid ON pushed_urls (rid)"
        )
        self._conn.commit()

    def get_pushed_urls(self, crawler: str) -> set[str]:
        rows = self._conn.execute(
            "SELECT url FROM pushed_urls WHERE crawler = ?", (crawler,)
        ).fetchall()
        return {row[0] for row in rows}

    def get_pushed_rids(self, crawler: str | None = None) -> set[str]:
        if crawler:
            rows = self._conn.execute(
                "SELECT rid FROM pushed_urls WHERE crawler = ?", (crawler,)
            ).fetchall()
        else:
            rows = self._conn.execute("SELECT rid FROM pushed_urls").fetchall()
        return {row[0] for row in rows}

    def record_push(
        self,
        url: str,
        rid: str,
        crawler: str,
        wave: int = 0,
        fmt: str = "json",
        pushed_at: float | None = None,
    ) -> None:
        self._conn.execute(
            """
            INSERT OR REPLACE INTO pushed_urls (url, rid, crawler, wave, fmt, pushed_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (url, rid, crawler, wave, fmt, pushed_at if pushed_at is not None else time.time()),
        )
        self._conn.commit()

    def delete_by_rids(self, rids: list[str]) -> int:
        if not rids:
            return 0
        cur = self._conn.executemany(
            "DELETE FROM pushed_urls WHERE rid = ?", [(rid,) for rid in rids]
        )
        self._conn.commit()
        return cur.rowcount

    def fetch_all(self, crawler: str | None = None) -> list[PushedRecord]:
        if crawler:
            rows = self._conn.execute(
                "SELECT url, rid, crawler, wave, fmt, pushed_at FROM pushed_urls WHERE crawler = ? ORDER BY pushed_at",
                (crawler,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT url, rid, crawler, wave, fmt, pushed_at FROM pushed_urls ORDER BY pushed_at"
            ).fetchall()
        return [PushedRecord(*row) for row in rows]

    def count(self, crawler: str | None = None) -> int:
        if crawler:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM pushed_urls WHERE crawler = ?", (crawler,)
            ).fetchone()
        else:
            row = self._conn.execute("SELECT COUNT(*) FROM pushed_urls").fetchone()
        return int(row[0]) if row else 0

    def close(self) -> None:
        self._conn.close()
