"""SKIP LOCKED worker loop: claim -> validate/upcast -> watermarked apply.

Processing one job (My Planning 005/007):

1. claim atomically (no two workers ever hold the same job),
2. load the immutable raw payload and upcast it to the latest contract,
   classifying any validation failure into the typed DLQ (no retry — a bad
   payload never gets better by trying again),
3. apply through the watermark UPSERT; a stale event is recorded as
   STALE_EVENT and dropped cleanly (job still finishes ``done``),
4. finish the job with an explicit status — nothing is left in limbo.
"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import asyncpg
from pydantic import ValidationError

from catalogmesh.contracts import LATEST_VERSION, UpcastError, item_key, upcast_to_latest
from catalogmesh.db.repo import (
    DlqErrorType,
    claim_next_job,
    finish_job,
    insert_dlq,
    upsert_canonical,
    upsert_shadow,
)
from catalogmesh.guard import STAGED_SOURCES
from catalogmesh.metrics import INGESTION_LAG_SECONDS
from catalogmesh.profiler import record_extra_profile
from catalogmesh.worker.classify import classify_validation_error, format_validation_error

logger = logging.getLogger(__name__)

ProcessOutcome = Literal["applied", "stale", "dlq", "failed"]


@dataclass
class WorkerStats:
    applied: int = 0
    stale: int = 0
    dlq: int = 0
    failed: int = 0

    @property
    def processed(self) -> int:
        return self.applied + self.stale + self.dlq + self.failed

    def record(self, outcome: ProcessOutcome) -> None:
        if outcome == "applied":
            self.applied += 1
        elif outcome == "stale":
            self.stale += 1
        elif outcome == "dlq":
            self.dlq += 1
        else:
            self.failed += 1


async def process_job(conn: asyncpg.Connection, job: asyncpg.Record) -> ProcessOutcome:
    """Process one claimed job to a terminal state on ``conn``."""
    job_id = int(job["job_id"])
    payload_id = int(job["payload_id"])
    merchant_id = str(job["merchant_id"])

    payload_row = await conn.fetchrow(
        """
        SELECT p.vertical, p.contract_version, p.payload, p.source_updated_at,
               p.received_at, p.run_id, r.source AS run_source
        FROM raw_payloads p
        LEFT JOIN ingestion_runs r ON r.run_id = p.run_id
        WHERE p.payload_id = $1
        """,
        payload_id,
    )
    if payload_row is None:
        # raw_payloads is append-only, so this is a referential bug, not data loss.
        await finish_job(conn, job_id=job_id, status="failed", last_error="raw payload missing")
        return "failed"

    # Queue wait dominates lag; observed once at processing start for every
    # terminal path (applied, stale, dlq) without threading state through exits.
    lag = (datetime.now(UTC) - payload_row["received_at"]).total_seconds()
    INGESTION_LAG_SECONDS.observe(max(0.0, lag))

    try:
        model = upcast_to_latest(
            str(payload_row["vertical"]),
            payload_row["payload"],
            from_version=int(payload_row["contract_version"]),
        )
        key = item_key(model)
    except ValidationError as exc:
        error_type = classify_validation_error(exc)
        detail = format_validation_error(exc)
        await insert_dlq(
            conn,
            payload_id=payload_id,
            merchant_id=merchant_id,
            error_type=error_type,
            error_detail=detail,
        )
        await finish_job(conn, job_id=job_id, status="dlq", last_error=detail)
        return "dlq"
    except UpcastError as exc:
        detail = str(exc)
        await insert_dlq(
            conn,
            payload_id=payload_id,
            merchant_id=merchant_id,
            error_type=DlqErrorType.SCHEMA_MISMATCH,
            error_detail=detail,
        )
        await finish_job(conn, job_id=job_id, status="dlq", last_error=detail)
        return "dlq"

    # Unmapped partner attributes (model_extra) are the schema-gap signal —
    # captured here, once, for every payload that validates, staged or not.
    extras = model.model_extra
    if extras:
        await record_extra_profile(
            conn,
            vertical=str(payload_row["vertical"]),
            merchant_id=merchant_id,
            extras=extras,
        )

    if payload_row["run_source"] in STAGED_SOURCES:
        # Bulk/poll syncs stage into the run's shadow; whether (and when)
        # this reaches the live catalog is the guard's decision, not ours.
        await upsert_shadow(
            conn,
            run_id=int(payload_row["run_id"]),
            merchant_id=merchant_id,
            item_key=key,
            contract_version=LATEST_VERSION,
            item=model.model_dump(mode="json"),
            source_updated_at=payload_row["source_updated_at"],
        )
        await finish_job(conn, job_id=job_id, status="done")
        return "applied"

    applied = await upsert_canonical(
        conn,
        merchant_id=merchant_id,
        item_key=key,
        contract_version=LATEST_VERSION,
        item=model.model_dump(mode="json"),
        source_updated_at=payload_row["source_updated_at"],
    )
    if not applied:
        live = payload_row["source_updated_at"]
        detail = (
            f"stale event: source_updated_at {live.isoformat()} is older than "
            "the live watermark; dropped without touching canonical_items"
        )
        await insert_dlq(
            conn,
            payload_id=payload_id,
            merchant_id=merchant_id,
            error_type=DlqErrorType.STALE_EVENT,
            error_detail=detail,
        )
        await finish_job(conn, job_id=job_id, status="done")
        return "stale"

    await finish_job(conn, job_id=job_id, status="done")
    return "applied"


async def run_worker(
    pool: asyncpg.Pool,
    *,
    stop_when_idle: bool = False,
    poll_interval: float = 0.05,
    max_jobs: int | None = None,
) -> WorkerStats:
    """Run the claim/process loop on one pooled connection.

    ``stop_when_idle`` exits when the queue is drained (tests, batch runs);
    otherwise the worker keeps polling. Unexpected faults park the job as
    ``failed`` with ``last_error`` and keep the loop alive — one broken job
    must not take down ingestion.
    """
    stats = WorkerStats()
    async with pool.acquire() as conn:
        while True:
            job = await claim_next_job(conn)
            if job is None:
                if stop_when_idle:
                    break
                await asyncio.sleep(poll_interval)
                continue
            try:
                outcome = await process_job(conn, job)
            except Exception as exc:  # infra fault: park the job, keep the loop alive
                logger.exception("job %s failed unexpectedly", job["job_id"])
                await finish_job(
                    conn,
                    job_id=int(job["job_id"]),
                    status="failed",
                    last_error=repr(exc),
                )
                stats.record("failed")
            else:
                stats.record(outcome)
            if max_jobs is not None and stats.processed >= max_jobs:
                break
    return stats
