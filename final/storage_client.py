"""Async HTTP client for Crawlbase Crawler Management, Push, and Cloud Storage APIs."""

from __future__ import annotations

import asyncio
import base64
import gzip
import json
import logging
from dataclasses import dataclass
from typing import Any

import httpx

from rate_limiter import AsyncTokenBucket

logger = logging.getLogger(__name__)


class ScrollExpiredError(RuntimeError):
    """Raised when a Storage API scroll cursor has expired or become invalid."""


@dataclass(frozen=True)
class DecodedItem:
    rid: str
    url: str
    stored_at: str | None
    original_status: int | None
    cb_status: int | None
    domain_complexity: str | None
    body: str


def decode_stored_item(item: dict[str, Any]) -> DecodedItem:
    """Decode a single item returned by POST /storage/bulk."""
    raw_b64 = str(item.get("body") or "")
    raw_bytes = base64.b64decode(raw_b64) if raw_b64 else b""
    if raw_bytes[:2] == b"\x1f\x8b":
        raw_bytes = gzip.decompress(raw_bytes)
    text = raw_bytes.decode("utf-8", errors="replace")

    # Live POST /storage/bulk returns pc_status while newer docs show cb_status.
    cb_status = item.get("cb_status") if "cb_status" in item else item.get("pc_status")
    original_status = item.get("original_status")

    domain_complexity: str | None = None
    cb_headers = str(item.get("callback_headers") or "")
    for segment in cb_headers.split("|"):
        if segment.lower().startswith("x-domain-complexity:"):
            domain_complexity = segment.split(":", 1)[1].strip() or None

    # Unwrap format=json inner envelope when present, keeping scraper= JSON untouched.
    stripped = text.lstrip()
    if stripped.startswith("{") and '"original_status"' in text and '"body"' in text:
        try:
            inner = json.loads(text)
            if (
                isinstance(inner, dict)
                and "original_status" in inner
                and "body" in inner
                and ("cb_status" in inner or "pc_status" in inner)
            ):
                domain_complexity = inner.get("domain_complexity") or domain_complexity
                if cb_status is None:
                    cb_status = inner.get("cb_status", inner.get("pc_status"))
                if original_status is None:
                    original_status = inner.get("original_status")
                text = str(inner["body"])
        except json.JSONDecodeError:
            pass

    return DecodedItem(
        rid=str(item["rid"]),
        url=str(item["url"]),
        stored_at=item.get("stored_at"),
        original_status=int(original_status) if original_status is not None else None,
        cb_status=int(cb_status) if cb_status is not None else None,
        domain_complexity=domain_complexity,
        body=text,
    )


class CrawlbaseClient:
    """Async client wrapping Crawlbase Crawler and Cloud Storage endpoints."""

    def __init__(
        self,
        token: str,
        base_url: str = "https://api.crawlbase.com",
        limiter: AsyncTokenBucket | None = None,
        client: httpx.AsyncClient | None = None,
        timeout: float = 60.0,
        max_retries: int = 5,
        base_backoff: float = 0.5,
    ) -> None:
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.limiter = limiter or AsyncTokenBucket(rate=30.0, capacity=1.0)
        self._external_client = client
        self._client: httpx.AsyncClient | None = client
        self.timeout = timeout
        self.max_retries = max_retries
        self.base_backoff = base_backoff

    async def __aenter__(self) -> "CrawlbaseClient":
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._client is not None and self._external_client is None:
            await self._client.aclose()
            self._client = None

    @property
    def http(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("CrawlbaseClient must be used inside 'async with'")
        return self._client

    def _retry_delay(self, resp: httpx.Response, attempt: int) -> float:
        retry_after = resp.headers.get("Retry-After")
        if retry_after:
            try:
                return min(float(retry_after), 30.0)
            except ValueError:
                pass
        return min(self.base_backoff * (2**attempt), 30.0)

    async def create_or_get_crawler(self, name: str) -> dict[str, Any]:
        resp = await self.http.post(
            f"{self.base_url}/crawler/{self.token}",
            json={"name": name},
        )
        if resp.status_code in (200, 201):
            action = "created"
        elif resp.status_code == 422:
            action = "already_exists"
        else:
            resp.raise_for_status()
            action = "created"

        details = await self.get_crawler(name)
        return {"action": action, "crawler": details}

    async def get_crawler(self, name: str) -> dict[str, Any]:
        resp = await self.http.get(f"{self.base_url}/crawler/{self.token}/{name}")
        resp.raise_for_status()
        return dict(resp.json())

    async def get_stats(self) -> dict[str, Any]:
        resp = await self.http.get(f"{self.base_url}/crawler/{self.token}/stats")
        resp.raise_for_status()
        return dict(resp.json())

    async def get_waiting_count(self, crawler_name: str) -> int:
        stats = await self.get_stats()
        for entry in stats.get("crawlers", []):
            if entry.get("name") == crawler_name:
                return int(entry.get("waiting", 0))
        return 0

    async def pause_crawler(self, name: str) -> dict[str, Any]:
        resp = await self.http.post(f"{self.base_url}/crawler/{self.token}/{name}/pause")
        resp.raise_for_status()
        return dict(resp.json())

    async def unpause_crawler(self, name: str) -> dict[str, Any]:
        resp = await self.http.post(f"{self.base_url}/crawler/{self.token}/{name}/unpause")
        resp.raise_for_status()
        return dict(resp.json())

    async def purge_crawler(self, name: str) -> dict[str, Any]:
        resp = await self.http.post(f"{self.base_url}/crawler/{self.token}/{name}/purge")
        resp.raise_for_status()
        return dict(resp.json())

    async def delete_crawler(self, name: str) -> dict[str, Any]:
        resp = await self.http.post(f"{self.base_url}/crawler/{self.token}/{name}/delete")
        resp.raise_for_status()
        return dict(resp.json())

    async def push_url(
        self,
        url: str,
        crawler: str,
        fmt: str = "json",
        queue_timeout: int | None = None,
        extra_params: dict[str, str] | None = None,
    ) -> str:
        params: dict[str, str] = {
            "token": self.token,
            "crawler": crawler,
            "callback": "true",
            "format": fmt,
            "url": url,
        }
        if queue_timeout is not None and queue_timeout > 0:
            params["queue_timeout"] = str(queue_timeout)
        if extra_params:
            params.update(extra_params)

        for attempt in range(self.max_retries):
            await self.limiter.acquire()
            resp = await self.http.get(f"{self.base_url}/", params=params)
            if resp.status_code == 200:
                return str(resp.json()["rid"])
            if resp.status_code in (429, 500, 502, 503, 504):
                delay = self._retry_delay(resp, attempt)
                logger.warning(
                    "Push HTTP %s for %s (attempt %s/%s); sleeping %.2fs",
                    resp.status_code,
                    url,
                    attempt + 1,
                    self.max_retries,
                    delay,
                )
                await asyncio.sleep(delay)
                continue
            resp.raise_for_status()
        raise RuntimeError(f"Exhausted retries pushing {url}")

    async def get_total_count(self) -> int:
        resp = await self.http.get(
            f"{self.base_url}/storage/total_count",
            params={"token": self.token},
        )
        resp.raise_for_status()
        data = resp.json()
        return int(data["totalCount"])

    async def scroll_rids_page(
        self,
        limit: int = 10_000,
        scroll_id: str | None = None,
        scroll_order: str = "desc",
    ) -> tuple[list[str], str | None]:
        params: dict[str, str | int] = {"token": self.token}
        if scroll_id is None:
            params["limit"] = limit
            params["scroll"] = "true"
            params["scroll_order"] = scroll_order
        else:
            params["scroll_id"] = scroll_id

        for attempt in range(self.max_retries):
            resp = await self.http.get(f"{self.base_url}/storage/rids", params=params)
            if resp.status_code == 429:
                delay = self._retry_delay(resp, attempt)
                logger.warning("Scroll 429; sleeping %.2fs", delay)
                await asyncio.sleep(delay)
                continue

            if scroll_id is not None and (
                resp.status_code in (400, 404, 500)
                or (resp.status_code >= 400 and "scroll" in resp.text.lower())
            ):
                raise ScrollExpiredError(
                    f"Scroll session invalid/expired (HTTP {resp.status_code}): {resp.text[:200]}"
                )

            if resp.status_code in (500, 502, 503, 504):
                delay = self._retry_delay(resp, attempt)
                logger.warning("Scroll HTTP %s; retrying in %.2fs", resp.status_code, delay)
                await asyncio.sleep(delay)
                continue

            resp.raise_for_status()
            payload = resp.json()
            return list(payload.get("rids", [])), payload.get("scroll_id")

        raise RuntimeError("Exhausted retries calling /storage/rids")

    async def bulk_fetch(
        self,
        rids: list[str],
        auto_delete: bool = False,
    ) -> list[DecodedItem]:
        if not rids:
            return []
        if len(rids) > 100:
            raise ValueError("bulk_fetch accepts at most 100 RIDs per call")

        for attempt in range(self.max_retries):
            resp = await self.http.post(
                f"{self.base_url}/storage/bulk",
                params={"token": self.token},
                json={"rids": rids, "auto_delete": auto_delete},
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                delay = self._retry_delay(resp, attempt)
                logger.warning("bulk_fetch HTTP %s; retrying in %.2fs", resp.status_code, delay)
                await asyncio.sleep(delay)
                continue
            resp.raise_for_status()
            return [decode_stored_item(item) for item in resp.json()]

        raise RuntimeError("Exhausted retries calling /storage/bulk")

    async def bulk_delete(self, rids: list[str]) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for i in range(0, len(rids), 100):
            batch = rids[i : i + 100]
            for attempt in range(self.max_retries):
                resp = await self.http.post(
                    f"{self.base_url}/storage/bulk_delete",
                    params={"token": self.token},
                    json={"rids": batch},
                )
                if resp.status_code == 429 or resp.status_code >= 500:
                    await asyncio.sleep(self._retry_delay(resp, attempt))
                    continue
                resp.raise_for_status()
                results.extend(resp.json())
                break
            else:
                raise RuntimeError("Exhausted retries calling /storage/bulk_delete")
        return results
