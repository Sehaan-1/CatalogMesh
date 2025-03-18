"""Contract tests for the REST poller: pagination, Retry-After-aware backoff
on 429/503, content dedup, and error surfacing."""

from typing import Any

import httpx
import pytest

from catalogmesh.transports import (
    PollError,
    RestPoller,
    RetryableHttpStatusError,
    TokenBucket,
)
from tests.conftest import seed_merchant

MERCHANT = "m-pos"
BASE_URL = "https://pos.example.test/api/items"


def _item(item_id: str) -> dict[str, Any]:
    return {
        "item_id": item_id,
        "name": f"Item {item_id}",
        "price": "8.99",
        "meal_periods": ["lunch"],
    }


def _make_poller(
    pool,
    handler,
    *,
    sleeps: list[float] | None = None,
    limiter: TokenBucket | None = None,
    max_attempts: int = 4,
    contract_version: int = 1,
) -> RestPoller:
    recorded = sleeps if sleeps is not None else []

    async def record(seconds: float) -> None:
        recorded.append(seconds)

    # Huge capacity/rate by default: the limiter never sleeps in tests, so the
    # only recorded waits are tenacity's Retry-After honors.
    bucket = limiter or TokenBucket(capacity=10_000, rate=10_000.0)
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return RestPoller(
        pool=pool,
        merchant_id=MERCHANT,
        base_url=BASE_URL,
        client=client,
        limiter=bucket,
        contract_version=contract_version,
        max_attempts=max_attempts,
        sleep=record,
    )


async def test_paginates_until_empty_page(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    pages: dict[str, list[dict[str, Any]]] = {
        "1": [_item("r1"), _item("r2")],
        "2": [_item("r3")],
        "3": [],
    }
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page", "1")
        seen.append(page)
        return httpx.Response(200, json=pages[page])

    poller = _make_poller(pool, handler)
    report = await poller.poll()

    assert seen == ["1", "2", "3"]
    assert report.accepted == 3
    assert report.duplicates == 0
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 3
        assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 3
        status = await conn.fetchval("SELECT status FROM ingestion_jobs LIMIT 1")
        run = await conn.fetchrow("SELECT source, status FROM ingestion_runs")
    assert status == "pending"  # non-blocking: worker applies later
    assert run["source"] == "poll"


async def test_429_backoff_honors_retry_after_then_succeeds(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    state = {"calls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        state["calls"] += 1
        page = request.url.params.get("page", "1")
        if state["calls"] == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        if page == "1":
            return httpx.Response(200, json=[_item("r1")])
        return httpx.Response(200, json=[])

    # Spy on the adaptive path: a 429 must trigger exactly one penalty.
    limiter = TokenBucket(capacity=10_000, rate=10_000.0)
    penalties: list[float] = []
    original_penalize = limiter.penalize

    def penalize_spy() -> None:
        penalties.append(limiter.rate)
        original_penalize()

    limiter.penalize = penalize_spy  # type: ignore[method-assign]

    sleeps: list[float] = []
    poller = _make_poller(pool, handler, sleeps=sleeps, limiter=limiter)
    report = await poller.poll()

    assert state["calls"] == 3  # 429, retried page 1, empty page 2
    assert sleeps == [7.0]  # the wait came from Retry-After, not a fixed sleep
    assert penalties == [10_000.0]  # one penalty, recorded before the halving
    assert report.accepted == 1
    # ...and the reward path recovered the rate after the healthy responses
    assert limiter.rate == limiter.baseline_rate


async def test_persistent_429_gives_up_after_max_attempts(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    state = {"calls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        state["calls"] += 1
        return httpx.Response(429, headers={"Retry-After": "0"})

    sleeps: list[float] = []
    poller = _make_poller(pool, handler, sleeps=sleeps, max_attempts=3)

    with pytest.raises(RetryableHttpStatusError) as excinfo:
        await poller.poll()

    assert excinfo.value.response.status_code == 429
    assert state["calls"] == 3  # attempted exactly max_attempts times
    assert sleeps == [0.0, 0.0]  # one Retry-After wait between attempts
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0


async def test_503_also_backs_off(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    state = {"calls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        state["calls"] += 1
        if state["calls"] == 1:
            return httpx.Response(503, headers={"Retry-After": "2"})
        page = request.url.params.get("page", "1")
        return httpx.Response(200, json=[_item("r1")] if page == "1" else [])

    sleeps: list[float] = []
    poller = _make_poller(pool, handler, sleeps=sleeps)
    report = await poller.poll()

    assert sleeps == [2.0]
    assert report.accepted == 1


async def test_unchanged_items_dedup_across_polls(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page", "1")
        return httpx.Response(200, json=[_item("r1")] if page == "1" else [])

    poller = _make_poller(pool, handler)
    first = await poller.poll()
    second = await poller.poll()

    assert first.accepted == 1
    assert second.accepted == 0
    assert second.duplicates == 1  # same content hash -> no new payload
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 1
        assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 1


async def test_non_200_response_raises_poll_error(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    poller = _make_poller(pool, handler)
    with pytest.raises(PollError, match="404"):
        await poller.poll()


async def test_non_array_page_raises_poll_error(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"not": "a list"})

    poller = _make_poller(pool, handler)
    with pytest.raises(PollError, match="not a JSON array"):
        await poller.poll()
