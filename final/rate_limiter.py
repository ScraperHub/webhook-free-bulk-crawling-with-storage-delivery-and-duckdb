"""Async token bucket rate limiter capped at Crawlbase's 30 URLs/s push limit."""

from __future__ import annotations

import asyncio
import time


class AsyncTokenBucket:
    """Strict token bucket that starts empty so no 1-second window exceeds `rate` calls."""

    def __init__(self, rate: float = 30.0, capacity: float = 1.0) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        if capacity < 1.0:
            raise ValueError("capacity must be >= 1.0")
        self.rate = rate
        self.capacity = capacity
        self.tokens = 0.0
        self.updated_at = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self.updated_at)
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                self.updated_at = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait_seconds = (1.0 - self.tokens) / self.rate
            await asyncio.sleep(wait_seconds)
