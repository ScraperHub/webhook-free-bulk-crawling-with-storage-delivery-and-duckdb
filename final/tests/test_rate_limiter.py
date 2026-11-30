from __future__ import annotations

import asyncio
import time

from rate_limiter import AsyncTokenBucket


def test_token_bucket_never_exceeds_30_per_second() -> None:
    async def run_burst() -> list[float]:
        limiter = AsyncTokenBucket(rate=30.0, capacity=1.0)
        timestamps: list[float] = []

        async def grab() -> None:
            await limiter.acquire()
            timestamps.append(time.monotonic())

        await asyncio.gather(*(grab() for _ in range(45)))
        return sorted(timestamps)

    stamps = asyncio.run(run_burst())
    assert len(stamps) == 45

    # Sliding 1.0-second window check: no window of width < 1.0s may hold > 30 events.
    for i, t_start in enumerate(stamps):
        in_window = sum(1 for t in stamps[i:] if t - t_start < 1.0)
        assert in_window <= 30, f"Exceeded 30 req/s in 1s window: {in_window}"
