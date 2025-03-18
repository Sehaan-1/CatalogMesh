"""Shared fixtures: contract-fixture loaders + hermetic Postgres for
integration tests.

The database fixture boots a throwaway PostgreSQL 16 via ``pgserver`` (bundled
binaries — no docker, no external service), applies migrations once per test
session, and truncates all tables between tests so each test starts from a
clean slate while sharing one server.
"""

import asyncio
import json
import tempfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import pgserver
import pytest

from catalogmesh.db import apply_pending_migrations, claim_next_job, create_pool
from catalogmesh.db.repo import enqueue_payload, ensure_merchant
from catalogmesh.worker import process_job

FIXTURES_ROOT = Path(__file__).resolve().parents[1] / "fixtures"

AWARE_TS = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)


def ts(hour: int, minute: int = 0) -> datetime:
    """A timezone-aware event timestamp (naive datetimes are rejected)."""
    return datetime(2026, 3, 1, hour, minute, tzinfo=UTC)


def all_fixtures() -> list[Path]:
    return sorted(FIXTURES_ROOT.rglob("*.json"))


def load_fixture(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def fixture_id(path: Path) -> str:
    return str(path.relative_to(FIXTURES_ROOT))


@pytest.fixture
def fixtures_root() -> Path:
    return FIXTURES_ROOT


@pytest.fixture(scope="session")
def test_db_uri() -> str:
    """Boot Postgres 16 (pgserver) and apply migrations once per session."""
    datadir = tempfile.mkdtemp(prefix="catalogmesh-pg-")
    server = pgserver.get_server(datadir)
    uri = server.get_uri()

    async def _migrate() -> None:
        conn = await asyncpg.connect(uri)
        try:
            applied = await apply_pending_migrations(conn)
            assert applied, "migrations must apply exactly once to a fresh database"
        finally:
            await conn.close()

    asyncio.run(_migrate())
    yield uri
    server.cleanup()


@pytest.fixture
async def pool(test_db_uri: str) -> AsyncIterator[asyncpg.Pool]:
    """Per-test pool with a truncated, migrated database."""
    test_pool = await create_pool(test_db_uri, min_size=4, max_size=8)
    async with test_pool.acquire() as conn:
        await conn.execute(
            "TRUNCATE ingestion_jobs, dlq_records, shadow_items, canonical_items, "
            "schema_gap_profiles, raw_payloads, ingestion_runs, merchants "
            "RESTART IDENTITY CASCADE"
        )
    yield test_pool
    await test_pool.close()


async def seed_merchant(
    pool: asyncpg.Pool,
    *,
    merchant_id: str = "m-test",
    vertical: str = "restaurant",
    name: str = "Test Merchant",
) -> None:
    async with pool.acquire() as conn:
        await ensure_merchant(conn, merchant_id=merchant_id, vertical=vertical, name=name)


async def enqueue(
    pool: asyncpg.Pool,
    payload: dict[str, Any],
    *,
    idempotency_key: str,
    source_updated_at: datetime,
    merchant_id: str = "m-test",
    contract_version: int = 1,
    run_id: int | None = None,
):
    async with pool.acquire() as conn:
        return await enqueue_payload(
            conn,
            merchant_id=merchant_id,
            payload=payload,
            idempotency_key=idempotency_key,
            source_updated_at=source_updated_at,
            contract_version=contract_version,
            run_id=run_id,
        )


async def process_one(pool: asyncpg.Pool) -> str | None:
    """Claim and process a single job; None when the queue is empty."""
    async with pool.acquire() as conn:
        job = await claim_next_job(conn)
        if job is None:
            return None
        return await process_job(conn, job)
