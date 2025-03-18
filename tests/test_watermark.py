"""Watermark guard: out-of-order events never regress live catalog state."""

from typing import Any

import asyncpg

from tests.conftest import enqueue, process_one, seed_merchant, ts


async def _load_item(pool: asyncpg.Pool, item_key: str) -> dict[str, Any] | None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT item, source_updated_at FROM canonical_items WHERE item_key = $1",
            item_key,
        )
    return dict(row) if row else None


async def _job_status(pool: asyncpg.Pool, idempotency_key: str) -> str:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT status FROM ingestion_jobs WHERE payload_id = "
            "(SELECT payload_id FROM raw_payloads WHERE idempotency_key = $1)",
            idempotency_key,
        )


async def test_out_of_order_older_event_never_overwrites_price(
    pool: asyncpg.Pool,
) -> None:
    await seed_merchant(pool)
    # newer price arrives first (in processing order)
    await enqueue(
        pool,
        {"item_id": "burger", "name": "Burger", "price": "5.00", "meal_periods": ["lunch"]},
        idempotency_key="price-new",
        source_updated_at=ts(12),
    )
    assert await process_one(pool) == "applied"

    # the older price arrives late
    await enqueue(
        pool,
        {"item_id": "burger", "name": "Burger", "price": "4.00", "meal_periods": ["lunch"]},
        idempotency_key="price-old",
        source_updated_at=ts(11),
    )
    assert await process_one(pool) == "stale"

    live = await _load_item(pool, "burger")
    assert live is not None
    assert live["item"]["price"] == "5.00"  # never regressed
    assert live["source_updated_at"] == ts(12)
    assert await _job_status(pool, "price-new") == "done"
    assert await _job_status(pool, "price-old") == "done"  # clean drop, not a failure

    async with pool.acquire() as conn:
        stale = await conn.fetchrow(
            "SELECT error_type, error_detail FROM dlq_records "
            "WHERE payload_id = (SELECT payload_id FROM raw_payloads "
            "WHERE idempotency_key = 'price-old')"
        )
        total_dlq = await conn.fetchval("SELECT count(*) FROM dlq_records")
    assert stale["error_type"] == "STALE_EVENT"
    assert "stale event" in stale["error_detail"]
    assert total_dlq == 1  # audited exactly once — nothing else failed


async def test_out_of_order_older_event_never_regresses_stock(
    pool: asyncpg.Pool,
) -> None:
    await seed_merchant(pool, merchant_id="m-super", vertical="supermarket")
    product = {
        "sku": "CHOC-1",
        "name": "Chocolate",
        "gtin": "4006381333931",
        "unit_price": "2.49",
        "stock_count": 500,
        "currency": "EUR",
    }
    await enqueue(
        pool,
        product,
        idempotency_key="stock-new",
        source_updated_at=ts(10),
        merchant_id="m-super",
    )
    assert await process_one(pool) == "applied"

    stale_product = {**product, "stock_count": 10}
    await enqueue(
        pool,
        stale_product,
        idempotency_key="stock-old",
        source_updated_at=ts(9),
        merchant_id="m-super",
    )
    assert await process_one(pool) == "stale"

    live = await _load_item(pool, "CHOC-1")
    assert live is not None
    assert live["item"]["stock_count"] == 500  # older stock never lands


async def test_newer_event_applies_after_older(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    await enqueue(
        pool,
        {"item_id": "coffee", "name": "Coffee", "price": "3.00", "meal_periods": ["breakfast"]},
        idempotency_key="coffee-1",
        source_updated_at=ts(9),
    )
    assert await process_one(pool) == "applied"
    await enqueue(
        pool,
        {"item_id": "coffee", "name": "Coffee", "price": "3.50", "meal_periods": ["breakfast"]},
        idempotency_key="coffee-2",
        source_updated_at=ts(10),
    )
    assert await process_one(pool) == "applied"

    live = await _load_item(pool, "coffee")
    assert live is not None
    assert live["item"]["price"] == "3.50"
    assert live["source_updated_at"] == ts(10)
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM dlq_records") == 0


async def test_equal_timestamp_reapply_is_idempotent(pool: asyncpg.Pool) -> None:
    # at-least-once redelivery of the same event (different keys) must be a
    # no-op in effect: >= keeps the row identical instead of dropping it
    await seed_merchant(pool)
    payload = {"item_id": "toast", "name": "Toast", "price": "2.00", "meal_periods": ["breakfast"]}
    await enqueue(pool, payload, idempotency_key="toast-1", source_updated_at=ts(9))
    assert await process_one(pool) == "applied"
    await enqueue(pool, payload, idempotency_key="toast-2", source_updated_at=ts(9))
    assert await process_one(pool) == "applied"

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT item_key, item FROM canonical_items WHERE item_key = 'toast'"
        )
    assert len(rows) == 1  # still one live row
    assert rows[0]["item"]["price"] == "2.00"
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM dlq_records") == 0  # equal ts is not stale
