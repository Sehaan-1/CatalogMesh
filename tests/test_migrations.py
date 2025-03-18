"""Migration runner + schema-invariant tests (append-only raw log)."""

import asyncpg
import pytest

from catalogmesh.db import applied_versions, apply_pending_migrations, enqueue_payload
from tests.conftest import AWARE_TS, seed_merchant


async def test_migrations_are_idempotent(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        assert await apply_pending_migrations(conn) == []
        assert await applied_versions(conn) == [
            "0001_initial_schema",
            "0002_shadow_and_guard",
            "0003_schema_gap_profiles",
        ]


async def test_expected_tables_exist(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    tables = {row["tablename"] for row in rows}
    assert {
        "merchants",
        "ingestion_runs",
        "raw_payloads",
        "canonical_items",
        "ingestion_jobs",
        "dlq_records",
        "schema_migrations",
        "shadow_items",
        "blast_radius_policies",
        "schema_gap_profiles",
    } <= tables


async def test_raw_payloads_reject_update(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    async with pool.acquire() as conn:
        result = await enqueue_payload(
            conn,
            merchant_id="m-test",
            payload={"item_id": "x"},
            idempotency_key="immutable-1",
            source_updated_at=AWARE_TS,
        )
        with pytest.raises(asyncpg.PostgresError, match="append-only"):
            await conn.execute(
                "UPDATE raw_payloads SET payload = '{}'::jsonb WHERE payload_id = $1",
                result.payload_id,
            )


async def test_raw_payloads_reject_delete(pool: asyncpg.Pool) -> None:
    await seed_merchant(pool)
    async with pool.acquire() as conn:
        result = await enqueue_payload(
            conn,
            merchant_id="m-test",
            payload={"item_id": "x"},
            idempotency_key="immutable-2",
            source_updated_at=AWARE_TS,
        )
        with pytest.raises(asyncpg.PostgresError, match="append-only"):
            await conn.execute("DELETE FROM raw_payloads WHERE payload_id = $1", result.payload_id)
        # row still there — the trigger fired instead of the delete
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM raw_payloads WHERE payload_id = $1",
                result.payload_id,
            )
            == 1
        )
