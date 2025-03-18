"""Deterministic token-bucket tests: burst, refill waits, adaptive penalty
and reward — all against an injected clock, no real time is spent."""

import pytest

from catalogmesh.transports import TokenBucket


class FakeClock:
    """Virtual clock: sleep() records the wait and fast-forwards time."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _bucket(fc: FakeClock, *, capacity: int = 1, rate: float = 2.0) -> TokenBucket:
    return TokenBucket(capacity=capacity, rate=rate, clock=fc.clock, sleep=fc.sleep)


async def test_burst_up_to_capacity_is_free() -> None:
    fc = FakeClock()
    bucket = _bucket(fc, capacity=3, rate=2.0)
    for _ in range(3):
        await bucket.acquire()
    assert fc.sleeps == []  # the whole burst drained instantly


async def test_over_capacity_waits_for_refill() -> None:
    fc = FakeClock()
    bucket = _bucket(fc, capacity=3, rate=2.0)
    for _ in range(3):
        await bucket.acquire()
    await bucket.acquire()  # empty bucket: deficit 1 token / rate 2 = 0.5s
    assert fc.sleeps == [0.5]
    await bucket.acquire()  # previous sleep refilled exactly one token
    assert fc.sleeps == [0.5, 0.5]


async def test_penalize_halves_rate_and_doubles_wait() -> None:
    fc = FakeClock()
    bucket = _bucket(fc, capacity=1, rate=2.0)
    await bucket.acquire()
    await bucket.acquire()  # drained; first wait = 1/2 = 0.5
    assert fc.sleeps == [0.5]

    bucket.penalize()  # partner said 429
    assert bucket.rate == 1.0
    await bucket.acquire()  # now the same token costs 1/1 = 1.0s
    assert fc.sleeps == [0.5, 1.0]


async def test_reward_grows_toward_baseline_only() -> None:
    fc = FakeClock()
    bucket = _bucket(fc, capacity=1, rate=8.0)
    bucket.penalize()
    bucket.penalize()
    assert bucket.rate == 2.0
    for _ in range(10):
        bucket.reward()
    assert bucket.rate == bucket.baseline_rate  # never grows past baseline
    assert bucket.rate == 8.0


async def test_rate_never_drops_below_floor() -> None:
    fc = FakeClock()
    bucket = _bucket(fc, capacity=1, rate=8.0)
    for _ in range(20):
        bucket.penalize()
    assert bucket.rate == bucket.min_rate
    assert bucket.rate > 0


async def test_acquire_more_than_capacity_rejected() -> None:
    fc = FakeClock()
    bucket = _bucket(fc, capacity=2, rate=1.0)
    with pytest.raises(ValueError, match="capacity"):
        await bucket.acquire(tokens=3)


def test_invalid_construction_rejected() -> None:
    with pytest.raises(ValueError, match="capacity"):
        TokenBucket(capacity=0, rate=1.0)
    with pytest.raises(ValueError, match="rate"):
        TokenBucket(capacity=1, rate=0.0)
    with pytest.raises(ValueError, match="min_rate_factor"):
        TokenBucket(capacity=1, rate=1.0, min_rate_factor=0.0)
