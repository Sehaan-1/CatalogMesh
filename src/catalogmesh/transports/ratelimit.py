"""Adaptive token bucket for outbound partner API calls.

Classic bucket (capacity burst, refill rate) plus the adaptive half: a 429/503
halves the rate toward a floor, a healthy response grows it back toward the
baseline. ``clock`` and ``sleep`` are injectable so tests are deterministic —
no test ever waits in real time (My Planning 008).
"""

import asyncio
import time
from collections.abc import Awaitable, Callable


class TokenBucket:
    """Rate limiter with penalty/reward adaptation around a baseline rate."""

    def __init__(
        self,
        *,
        capacity: int,
        rate: float,
        min_rate_factor: float = 0.0625,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if rate <= 0:
            raise ValueError("rate must be > 0")
        if not 0 < min_rate_factor <= 1:
            raise ValueError("min_rate_factor must be in (0, 1]")
        self.capacity = float(capacity)
        self.baseline_rate = rate
        self.rate = rate
        self.min_rate = rate * min_rate_factor
        self._clock = clock
        self._sleep = sleep
        self._tokens = float(capacity)
        self._updated = clock()

    def _refill(self) -> None:
        now = self._clock()
        elapsed = now - self._updated
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
            self._updated = now

    async def acquire(self, tokens: float = 1.0) -> None:
        """Consume ``tokens``, sleeping only when the bucket is empty."""
        if tokens > self.capacity:
            raise ValueError("cannot acquire more than capacity at once")
        self._refill()
        if self._tokens < tokens:
            deficit = tokens - self._tokens
            await self._sleep(deficit / self.rate)
            self._refill()
        self._tokens = max(0.0, self._tokens - tokens)

    def penalize(self) -> None:
        """Partner pushed back (429/503): halve the rate down to the floor."""
        self.rate = max(self.min_rate, self.rate / 2)

    def reward(self) -> None:
        """Healthy response: grow 1.5x back toward (never above) baseline."""
        self.rate = min(self.baseline_rate, self.rate * 1.5)
