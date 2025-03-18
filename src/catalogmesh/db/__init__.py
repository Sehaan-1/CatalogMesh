"""Postgres persistence: migrations, pool, and repositories."""

from catalogmesh.db.migrate import applied_versions, apply_pending_migrations
from catalogmesh.db.pool import create_pool
from catalogmesh.db.repo import (
    DlqErrorType,
    EnqueueResult,
    claim_next_job,
    enqueue_payload,
    ensure_merchant,
    finish_job,
    insert_dlq,
    start_run,
    upsert_canonical,
)

__all__ = [
    "DlqErrorType",
    "EnqueueResult",
    "apply_pending_migrations",
    "applied_versions",
    "claim_next_job",
    "create_pool",
    "ensure_merchant",
    "enqueue_payload",
    "finish_job",
    "insert_dlq",
    "start_run",
    "upsert_canonical",
]
