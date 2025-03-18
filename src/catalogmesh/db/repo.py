"""Repositories: append-only enqueue, SKIP LOCKED claiming, watermarked
canonical upsert, and typed DLQ writes.

Every function is a thin, explicit SQL statement — policy (what is stale, what
is a duplicate) lives in constraints and in the worker, not here.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

import asyncpg

from catalogmesh.metrics import DLQ_RATE_BY_ERROR_TYPE


class DlqErrorType(StrEnum):
    """Typed failure taxonomy for dlq_records (fixed by the queue design)."""

    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"
    STALE_EVENT = "STALE_EVENT"
    INVALID_PRICE = "INVALID_PRICE"
    MISSING_GTIN = "MISSING_GTIN"


JobStatus = Literal["done", "dlq", "failed"]


@dataclass(frozen=True)
class EnqueueResult:
    """Outcome of an enqueue: ``created=False`` means a duplicate no-op."""

    payload_id: int
    created: bool


async def ensure_merchant(
    conn: asyncpg.Connection,
    *,
    merchant_id: str,
    vertical: str,
    name: str,
) -> None:
    """Idempotently register a merchant (upserts nothing on conflict)."""
    await conn.execute(
        """
        INSERT INTO merchants (merchant_id, vertical, name)
        VALUES ($1, $2, $3)
        ON CONFLICT (merchant_id) DO NOTHING
        """,
        merchant_id,
        vertical,
        name,
    )


async def start_run(
    conn: asyncpg.Connection,
    *,
    merchant_id: str,
    source: Literal["webhook", "poll", "csv", "cli"],
) -> int:
    """Open an ingestion run and return its id."""
    return int(
        await conn.fetchval(
            "INSERT INTO ingestion_runs (merchant_id, source) VALUES ($1, $2) RETURNING run_id",
            merchant_id,
            source,
        )
    )


async def enqueue_payload(
    conn: asyncpg.Connection,
    *,
    merchant_id: str,
    payload: Mapping[str, Any],
    idempotency_key: str,
    source_updated_at: datetime,
    contract_version: int = 1,
    run_id: int | None = None,
) -> EnqueueResult:
    """Persist a payload and create its job in one transaction.

    Duplicate ``idempotency_key`` is a no-op: the existing payload_id is
    returned with ``created=False`` and no second job is queued (My Planning
    006). Validation deliberately does not happen here — the raw log accepts
    anything; the worker validates and classifies failures.
    """
    if source_updated_at.tzinfo is None:
        raise ValueError("source_updated_at must be timezone-aware")
    async with conn.transaction():
        vertical = await conn.fetchval(
            "SELECT vertical FROM merchants WHERE merchant_id = $1", merchant_id
        )
        if vertical is None:
            raise ValueError(f"unknown merchant {merchant_id!r}")
        payload_id = await conn.fetchval(
            """
            INSERT INTO raw_payloads (
                merchant_id, run_id, vertical, contract_version,
                idempotency_key, payload, source_updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING payload_id
            """,
            merchant_id,
            run_id,
            vertical,
            contract_version,
            idempotency_key,
            dict(payload),
            source_updated_at,
        )
        if payload_id is None:
            existing = await conn.fetchval(
                "SELECT payload_id FROM raw_payloads WHERE idempotency_key = $1",
                idempotency_key,
            )
            return EnqueueResult(payload_id=int(existing), created=False)
        await conn.execute(
            "INSERT INTO ingestion_jobs (payload_id, merchant_id) VALUES ($1, $2)",
            int(payload_id),
            merchant_id,
        )
        return EnqueueResult(payload_id=int(payload_id), created=True)


@dataclass(frozen=True)
class BatchRow:
    """One row of a bulk enqueue: payload bytes + identity + event time."""

    payload: Mapping[str, Any]
    idempotency_key: str
    source_updated_at: datetime


@dataclass(frozen=True)
class BatchEnqueueResult:
    """Bulk enqueue outcome: ``created`` maps key -> payload_id for new rows only."""

    created: dict[str, int]


async def enqueue_payload_batch(
    conn: asyncpg.Connection,
    *,
    merchant_id: str,
    contract_version: int,
    rows: Sequence[BatchRow],
    run_id: int | None = None,
) -> BatchEnqueueResult:
    """Bulk variant of :func:`enqueue_payload` for chunked transports.

    One transaction, one multi-row ``INSERT ... ON CONFLICT DO NOTHING`` via
    ``jsonb_to_recordset`` — identical semantics to the single-row path
    (duplicate keys skipped, jobs only for created rows) but O(1) round trips
    per chunk instead of O(rows), which is what makes a 50k-row CSV ingest
    finish in seconds rather than minutes.
    """
    if not rows:
        return BatchEnqueueResult(created={})
    if any(row.source_updated_at.tzinfo is None for row in rows):
        raise ValueError("source_updated_at must be timezone-aware")
    async with conn.transaction():
        vertical = await conn.fetchval(
            "SELECT vertical FROM merchants WHERE merchant_id = $1", merchant_id
        )
        if vertical is None:
            raise ValueError(f"unknown merchant {merchant_id!r}")
        wire = [
            {
                "key": row.idempotency_key,
                "payload": dict(row.payload),
                "ts": row.source_updated_at.isoformat(),
            }
            for row in rows
        ]
        created_rows = await conn.fetch(
            """
            INSERT INTO raw_payloads (
                merchant_id, run_id, vertical, contract_version,
                idempotency_key, payload, source_updated_at
            )
            SELECT $1, $2, $3, $4, r.key, r.payload, r.ts
            FROM jsonb_to_recordset($5::jsonb) AS r(payload jsonb, key text, ts timestamptz)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING payload_id, idempotency_key
            """,
            merchant_id,
            run_id,
            vertical,
            contract_version,
            wire,
        )
        created = {str(row["idempotency_key"]): int(row["payload_id"]) for row in created_rows}
        if created:
            await conn.execute(
                """
                INSERT INTO ingestion_jobs (payload_id, merchant_id)
                SELECT payload_id, $1 FROM raw_payloads WHERE payload_id = ANY($2)
                """,
                merchant_id,
                list(created.values()),
            )
        return BatchEnqueueResult(created=created)


async def upsert_shadow(
    conn: asyncpg.Connection,
    *,
    run_id: int,
    merchant_id: str,
    item_key: str,
    contract_version: int,
    item: Mapping[str, Any],
    source_updated_at: datetime,
) -> bool:
    """Stage one validated item into the run's shadow.

    Staging is last-write-wins within a run (job order = file/page order);
    the watermark comparison happens at publish time, against live state.
    Returns True — shadow upserts cannot be stale, only uncommitted.
    """
    row = await conn.fetchrow(
        """
        INSERT INTO shadow_items (
            run_id, merchant_id, item_key, contract_version, item, source_updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (run_id, merchant_id, item_key) DO UPDATE
        SET item              = EXCLUDED.item,
            contract_version   = EXCLUDED.contract_version,
            source_updated_at  = EXCLUDED.source_updated_at,
            staged_at          = now()
        RETURNING run_id
        """,
        run_id,
        merchant_id,
        item_key,
        contract_version,
        dict(item),
        source_updated_at,
    )
    return row is not None


async def claim_next_job(conn: asyncpg.Connection) -> asyncpg.Record | None:
    """Atomically claim the oldest pending job.

    FOR UPDATE SKIP LOCKED guarantees two parallel workers never claim the
    same row: the second worker skips the locked row instead of blocking.
    ``attempts`` increments in the same statement, so a double-claim would be
    observable as attempts > 1 (the concurrency tests assert it never happens).
    """
    return await conn.fetchrow(
        """
        UPDATE ingestion_jobs
        SET status = 'processing', claimed_at = now(), attempts = attempts + 1
        WHERE job_id = (
            SELECT job_id
            FROM ingestion_jobs
            WHERE status = 'pending'
            ORDER BY job_id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING job_id, payload_id, merchant_id, attempts
        """
    )


async def finish_job(
    conn: asyncpg.Connection,
    *,
    job_id: int,
    status: JobStatus,
    last_error: str | None = None,
) -> None:
    """Complete a claimed job; the status guard refuses non-processing rows."""
    await conn.execute(
        """
        UPDATE ingestion_jobs
        SET status = $2, processed_at = now(), last_error = $3
        WHERE job_id = $1 AND status = 'processing'
        """,
        job_id,
        status,
        last_error,
    )


async def upsert_canonical(
    conn: asyncpg.Connection,
    *,
    merchant_id: str,
    item_key: str,
    contract_version: int,
    item: Mapping[str, Any],
    source_updated_at: datetime,
) -> bool:
    """Apply an item atomically with the watermark guard.

    Returns True if the row was inserted/updated, False if the event was
    stale (``source_updated_at`` older than the live watermark) and therefore
    dropped — no row returned means no write happened (My Planning 007).
    Equal timestamps re-apply: that is what makes at-least-once reprocessing
    idempotent.
    """
    row = await conn.fetchrow(
        """
        INSERT INTO canonical_items (
            merchant_id, item_key, contract_version, item, source_updated_at
        )
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (merchant_id, item_key) DO UPDATE
        SET item              = EXCLUDED.item,
            contract_version   = EXCLUDED.contract_version,
            source_updated_at  = EXCLUDED.source_updated_at,
            updated_at         = now()
        WHERE EXCLUDED.source_updated_at >= canonical_items.source_updated_at
        RETURNING merchant_id
        """,
        merchant_id,
        item_key,
        contract_version,
        dict(item),
        source_updated_at,
    )
    return row is not None


async def insert_dlq(
    conn: asyncpg.Connection,
    *,
    payload_id: int,
    merchant_id: str,
    error_type: DlqErrorType,
    error_detail: str,
) -> None:
    """Record a typed failure; retries never duplicate the record."""
    DLQ_RATE_BY_ERROR_TYPE.inc(error_type.value)
    await conn.execute(
        """
        INSERT INTO dlq_records (payload_id, merchant_id, error_type, error_detail)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (payload_id, error_type) DO NOTHING
        """,
        payload_id,
        merchant_id,
        error_type.value,
        error_detail,
    )
