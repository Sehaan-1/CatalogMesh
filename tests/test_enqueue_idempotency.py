"""Duplicate payloads are no-ops — sequentially and under concurrency."""

import asyncio
from datetime import datetime

import asyncpg
import pytest

from catalogmesh.db import enqueue_payload, start_run
from tests.conftest import AWARE_TS, enqueue, seed_merchant


async def test_duplicate_enqueue_is_noop(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    first = await enqueue(
        pool,
        {"item_id": "r1", "name": "Burger", "price": "8.99", "meal_periods": ["lunch"]},
        idempotency_key="dup-1",
        source_updated_at=AWARE_TS,
    )
    second = await enqueue(
        pool,
        {"item_id": "r1", "name": "Burger", "price": "8.99", "meal_periods": ["lunch"]},
        idempotency_key="dup-1",
        source_updated_at=AWARE_TS,
    )
    assert first.created is True
    assert second.created is False
    assert second.payload_id == first.payload_id

    async with pool.acquire() as conn:
        counts = await conn.fetchrow(
            "SELECT (SELECT count(*) FROM raw_payloads) AS payloads, "
            "(SELECT count(*) FROM ingestion_jobs) AS jobs"
        )
    assert counts["payloads"] == 1
    assert counts["jobs"] == 1


async def test_concurrent_duplicate_enqueue_creates_single_row(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    payload = {"item_id": "r2", "name": "Fries", "price": "3.00", "meal_periods": ["lunch"]}

    async def do_enqueue():
        async with pool.acquire() as conn:
            return await enqueue_payload(
                conn,
                merchant_id="m-test",
                payload=payload,
                idempotency_key="race-1",
                source_updated_at=AWARE_TS,
            )

    results = await asyncio.gather(do_enqueue(), do_enqueue())
    # the unique index arbitrates: exactly one insert wins, both report the row
    assert sum(1 for r in results if r.created) == 1
    assert results[0].payload_id == results[1].payload_id

    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 1
        assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 1


async def test_enqueue_requires_known_merchant(pool: asyncpg.Pool) -> None:
    with pytest.raises(ValueError, match="unknown merchant"):
        await enqueue(pool, {"item_id": "x"}, idempotency_key="k", source_updated_at=AWARE_TS)


async def test_enqueue_rejects_naive_timestamp(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    with pytest.raises(ValueError, match="timezone-aware"):
        await enqueue(
            pool,
            {"item_id": "x"},
            idempotency_key="naive-ts",
            source_updated_at=datetime(2026, 3, 1, 12, 0),  # deliberately naive
        )


async def test_enqueue_links_ingestion_run(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id="m-test", source="webhook")
        result = await enqueue_payload(
            conn,
            merchant_id="m-test",
            payload={"item_id": "r3"},
            idempotency_key="with-run",
            source_updated_at=AWARE_TS,
            run_id=run_id,
        )
        stored_run = await conn.fetchval(
            "SELECT run_id FROM raw_payloads WHERE payload_id = $1", result.payload_id
        )
        run = await conn.fetchrow(
            "SELECT source, status FROM ingestion_runs WHERE run_id = $1", run_id
        )
    assert stored_run == run_id
    assert run["source"] == "webhook"
    assert run["status"] == "running"


async def test_enqueue_denormalizes_vertical_for_replay(pool: asyncpg.Pool) -> None:
    # vertical rides on the event itself so replay needs no joins
    await seed_merchant(pool, merchant_id="m-super", vertical="supermarket")
    result = await enqueue(
        pool,
        {
            "sku": "S1",
            "name": "Chocolate",
            "gtin": "4006381333931",
            "unit_price": "2.49",
            "stock_count": 10,
        },
        idempotency_key="vert-1",
        source_updated_at=AWARE_TS,
        merchant_id="m-super",
    )
    async with pool.acquire() as conn:
        vertical = await conn.fetchval(
            "SELECT vertical FROM raw_payloads WHERE payload_id = $1", result.payload_id
        )
    assert vertical == "supermarket"
