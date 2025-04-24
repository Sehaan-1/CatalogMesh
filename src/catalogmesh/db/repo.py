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

# Caller-facing outcome of a persisted payload: the webhook receiver only
# promises "202 accepted", so this collapses the raw job state into the three
# answers a partner polling by payload_id actually needs (plus "failed" for a
# job that died without a typed DLQ record).
PayloadOutcomeStatus = Literal["pending", "processed", "dlq", "failed"]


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


@dataclass(frozen=True)
class PayloadDlqInfo:
    """One typed DLQ record attached to a payload (summary view, no raw body)."""

    dlq_id: int
    error_type: str
    error_detail: str
    created_at: datetime
    replayed_at: datetime | None

    @property
    def is_open(self) -> bool:
        return self.replayed_at is None

    def as_dict(self) -> dict[str, object]:
        return {
            "dlq_id": self.dlq_id,
            "error_type": self.error_type,
            "error_detail": self.error_detail,
            "created_at": self.created_at.isoformat(),
            "replayed_at": self.replayed_at.isoformat() if self.replayed_at else None,
            "open": self.is_open,
        }


@dataclass(frozen=True)
class PayloadStatus:
    """Outcome lookup for one payload_id returned by a 202 webhook accept.

    ``status`` is the normalized caller-facing outcome (pending / processed /
    dlq / failed); ``job_status`` keeps the raw ``ingestion_jobs.status`` for
    operators. The raw payload body is deliberately absent unless the caller
    explicitly opted in via ``include_payload`` (see :func:`get_payload_status`).
    """

    payload_id: int
    merchant_id: str
    vertical: str
    contract_version: int
    status: PayloadOutcomeStatus
    job_status: str | None
    job_id: int | None
    attempts: int
    received_at: datetime
    source_updated_at: datetime
    job_created_at: datetime | None
    claimed_at: datetime | None
    processed_at: datetime | None
    last_error: str | None
    dlq_records: tuple[PayloadDlqInfo, ...] = ()
    payload: Mapping[str, Any] | None = None

    @property
    def pending(self) -> bool:
        return self.status == "pending"

    @property
    def processed(self) -> bool:
        return self.status == "processed"

    @property
    def in_dlq(self) -> bool:
        """True while any DLQ record for this payload is still open."""
        return any(record.is_open for record in self.dlq_records)

    # Conventional alias for callers that probe `is_in_dlq`.
    @property
    def is_in_dlq(self) -> bool:
        return self.in_dlq

    def as_dict(self, *, include_payload: bool = False) -> dict[str, Any]:
        """JSON-ready view; the raw payload is included only on explicit opt-in."""
        open_dlq = [r for r in self.dlq_records if r.is_open]
        primary_dlq = (
            open_dlq[-1] if open_dlq else (self.dlq_records[-1] if self.dlq_records else None)
        )
        result: dict[str, Any] = {
            "payload_id": self.payload_id,
            "merchant_id": self.merchant_id,
            "vertical": self.vertical,
            "contract_version": self.contract_version,
            "status": self.status,
            "state": self.status,
            "outcome": self.status,
            "job_status": self.job_status,
            "job_id": self.job_id,
            "pending": self.pending,
            "processed": self.processed,
            "in_dlq": self.in_dlq,
            "is_in_dlq": self.in_dlq,
            "dlq_count": len(self.dlq_records),
            "open_dlq_count": len(open_dlq),
            "error_type": primary_dlq.error_type if primary_dlq else None,
            "error_detail": primary_dlq.error_detail if primary_dlq else self.last_error,
            "last_error": self.last_error,
            "attempts": self.attempts,
            "received_at": self.received_at.isoformat(),
            "source_updated_at": self.source_updated_at.isoformat(),
            "created_at": self.job_created_at.isoformat() if self.job_created_at else None,
            "claimed_at": self.claimed_at.isoformat() if self.claimed_at else None,
            "processed_at": self.processed_at.isoformat() if self.processed_at else None,
            "dlq": primary_dlq.as_dict() if primary_dlq else None,
            "dlq_records": [r.as_dict() for r in self.dlq_records],
        }
        if include_payload and self.payload is not None:
            result["payload"] = dict(self.payload)
        return result


async def get_payload_status(
    conn: asyncpg.Connection,
    payload_id: int,
    *,
    include_payload: bool = False,
) -> PayloadStatus | None:
    """Look up the eventual outcome of one payload by ``payload_id``.

    Returns ``None`` for an unknown id (the HTTP layer maps that to 404).
    The default query never selects ``raw_payloads.payload``, so polling a
    202 response cannot leak the stored body; pass ``include_payload=True``
    only for an authenticated operator/debug caller that needs it.
    """
    row = await conn.fetchrow(
        """
        SELECT p.payload_id, p.merchant_id, p.vertical, p.contract_version,
               p.source_updated_at, p.received_at,
               j.job_id, j.status AS job_status, j.attempts,
               j.created_at AS job_created_at, j.claimed_at,
               j.processed_at, j.last_error
        FROM raw_payloads p
        LEFT JOIN LATERAL (
            SELECT job_id, status, attempts, created_at, claimed_at,
                   processed_at, last_error
            FROM ingestion_jobs
            WHERE payload_id = p.payload_id
            ORDER BY job_id DESC
            LIMIT 1
        ) j ON TRUE
        WHERE p.payload_id = $1
        """,
        payload_id,
    )
    if row is None:
        return None

    dlq_rows = await conn.fetch(
        """
        SELECT dlq_id, error_type, error_detail, created_at, replayed_at
        FROM dlq_records
        WHERE payload_id = $1
        ORDER BY dlq_id
        """,
        payload_id,
    )
    dlq_records = tuple(
        PayloadDlqInfo(
            dlq_id=int(d["dlq_id"]),
            error_type=str(d["error_type"]),
            error_detail=str(d["error_detail"]),
            created_at=d["created_at"],
            replayed_at=d["replayed_at"],
        )
        for d in dlq_rows
    )
    has_open_dlq = any(r.is_open for r in dlq_records)

    job_status = str(row["job_status"]) if row["job_status"] is not None else None
    if job_status == "done":
        status: PayloadOutcomeStatus = "processed"
    elif job_status == "dlq" or has_open_dlq:
        # An open DLQ record is the outcome even if the job row says failed.
        status = "dlq"
    elif job_status == "failed":
        status = "failed"
    else:
        # pending, processing, or (anomalously) no job row yet.
        status = "pending"

    payload: Mapping[str, Any] | None = None
    if include_payload:
        raw = await conn.fetchval(
            "SELECT payload FROM raw_payloads WHERE payload_id = $1", payload_id
        )
        payload = dict(raw) if isinstance(raw, Mapping) else None

    return PayloadStatus(
        payload_id=int(row["payload_id"]),
        merchant_id=str(row["merchant_id"]),
        vertical=str(row["vertical"]),
        contract_version=int(row["contract_version"]),
        status=status,
        job_status=job_status,
        job_id=int(row["job_id"]) if row["job_id"] is not None else None,
        attempts=int(row["attempts"]) if row["attempts"] is not None else 0,
        received_at=row["received_at"],
        source_updated_at=row["source_updated_at"],
        job_created_at=row["job_created_at"],
        claimed_at=row["claimed_at"],
        processed_at=row["processed_at"],
        last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        dlq_records=dlq_records,
        payload=payload,
    )


# Readable aliases: the HTTP layer and CLI both think in "lookup" terms.
lookup_payload_status = get_payload_status
fetch_payload_status = get_payload_status
get_webhook_payload_status = get_payload_status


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
