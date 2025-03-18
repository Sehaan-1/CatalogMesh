"""Concurrency proof: parallel workers never double-claim a job, retries are
idempotent, and an infra fault parks one job without killing the loop."""

import asyncio

import asyncpg
import pytest

from catalogmesh.worker import loop as worker_loop
from catalogmesh.worker import run_worker
from tests.conftest import enqueue, process_one, seed_merchant, ts


def _restaurant_item(item_id: str) -> dict[str, object]:
    return {
        "item_id": item_id,
        "name": f"Item {item_id}",
        "price": "9.99",
        "meal_periods": ["lunch"],
    }


async def _seed_jobs(pool: asyncpg.Pool, count: int) -> None:
    await seed_merchant(pool)
    for index in range(count):
        await enqueue(
            pool,
            _restaurant_item(f"item-{index}"),
            idempotency_key=f"job-{index}",
            source_updated_at=ts(12),
        )


async def test_two_parallel_workers_never_double_process(pool: asyncpg.Pool) -> None:
    await _seed_jobs(pool, 30)

    stats_a, stats_b = await asyncio.gather(
        run_worker(pool, stop_when_idle=True, poll_interval=0.01),
        run_worker(pool, stop_when_idle=True, poll_interval=0.01),
    )

    # every job processed exactly once across both workers
    assert stats_a.processed + stats_b.processed == 30

    async with pool.acquire() as conn:
        # attempts == 1 proves the claim was never taken twice (SKIP LOCKED);
        # any double-claim would surface as attempts > 1
        bad = await conn.fetchval(
            "SELECT count(*) FROM ingestion_jobs "
            "WHERE attempts <> 1 OR status <> 'done' OR processed_at IS NULL"
        )
        assert bad == 0
        assert await conn.fetchval("SELECT count(*) FROM canonical_items") == 30
        assert await conn.fetchval("SELECT count(*) FROM dlq_records") == 0
        # every payload applied under a single, consistent watermark
        distinct = await conn.fetchval(
            "SELECT count(DISTINCT source_updated_at) FROM canonical_items"
        )
        assert distinct == 1


async def test_reprocessing_after_crash_is_idempotent(pool: asyncpg.Pool) -> None:
    """Simulates a worker dying after apply but before finish_job: the job is
    requeued, reclaimed (attempts=2), and re-applied with identical result."""
    await seed_merchant(pool)
    await enqueue(
        pool,
        _restaurant_item("crash-1"),
        idempotency_key="crash-1",
        source_updated_at=ts(12),
    )
    assert await process_one(pool) == "applied"

    async with pool.acquire() as conn:
        before = await conn.fetchrow(
            "SELECT item, source_updated_at FROM canonical_items WHERE item_key = 'crash-1'"
        )
        # crash window: applied but never finished — put it back like a requeue
        await conn.execute(
            "UPDATE ingestion_jobs SET status = 'pending', claimed_at = NULL, "
            "processed_at = NULL WHERE status = 'done'"
        )

    assert await process_one(pool) == "applied"  # equal timestamp re-applies

    async with pool.acquire() as conn:
        after = await conn.fetchrow(
            "SELECT item, source_updated_at FROM canonical_items WHERE item_key = 'crash-1'"
        )
        attempts = await conn.fetchval(
            "SELECT attempts FROM ingestion_jobs WHERE payload_id = "
            "(SELECT payload_id FROM raw_payloads WHERE idempotency_key = 'crash-1')"
        )
        dlq_count = await conn.fetchval("SELECT count(*) FROM dlq_records")
        job_status = await conn.fetchval(
            "SELECT status FROM ingestion_jobs WHERE payload_id = "
            "(SELECT payload_id FROM raw_payloads WHERE idempotency_key = 'crash-1')"
        )
    assert attempts == 2  # the retry happened...
    assert after["item"] == before["item"]  # ...with zero state change
    assert after["source_updated_at"] == before["source_updated_at"]
    assert dlq_count == 0
    assert job_status == "done"


async def test_worker_parks_faulty_job_and_continues(
    pool: asyncpg.Pool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Failure injection: the first job raises an unexpected infra fault; the
    worker must park it as ``failed`` (with last_error) and keep processing."""
    await _seed_jobs(pool, 2)

    real_process = worker_loop.process_job
    calls = {"count": 0}

    async def flaky_process(conn, job):
        calls["count"] += 1
        if calls["count"] == 1:
            raise RuntimeError("simulated infra fault")
        return await real_process(conn, job)

    monkeypatch.setattr(worker_loop, "process_job", flaky_process)
    stats = await run_worker(pool, stop_when_idle=True, poll_interval=0.01)

    assert stats.failed == 1
    assert stats.applied == 1

    async with pool.acquire() as conn:
        failed = await conn.fetchrow(
            "SELECT status, last_error FROM ingestion_jobs WHERE status = 'failed'"
        )
        done_count = await conn.fetchval(
            "SELECT count(*) FROM ingestion_jobs WHERE status = 'done'"
        )
    assert failed is not None
    assert "simulated infra fault" in failed["last_error"]
    assert done_count == 1
