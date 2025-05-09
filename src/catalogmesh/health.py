"""Per-merchant health and catalog freshness — shared by the CLI
``freshness-check`` and the ``/health/merchants`` endpoint (one SQL source,
so the cron alert and the HTTP probe can never disagree).
"""

from dataclasses import dataclass
from datetime import datetime

import asyncpg

# Default freshness budget: an hourly-fed catalog misses one cycle at 3600s.
DEFAULT_MAX_AGE_SECONDS = 3600.0


@dataclass(frozen=True)
class MerchantHealth:
    merchant_id: str
    last_payload_at: datetime | None  # newest raw payload received
    catalog_age_seconds: float | None  # None = never published an item
    pending_jobs: int
    dlq_records: int
    fresh: bool
    open_dlq_records: int = 0  # replayed_at IS NULL: still needs attention
    replayed_dlq_records: int = 0  # replayed_at IS NOT NULL: resolved history
    blocked_runs: int = 0  # runs awaiting approval (blocked_pending_approval)
    oldest_pending_job_age_seconds: float | None = None  # None = no pending work

    def as_dict(self) -> dict[str, object]:
        return {
            "merchant_id": self.merchant_id,
            "last_payload_at": self.last_payload_at.isoformat() if self.last_payload_at else None,
            "catalog_age_seconds": round(self.catalog_age_seconds, 3)
            if self.catalog_age_seconds is not None
            else None,
            "pending_jobs": self.pending_jobs,
            "dlq_records": self.dlq_records,
            "open_dlq_records": self.open_dlq_records,
            "replayed_dlq_records": self.replayed_dlq_records,
            "blocked_runs": self.blocked_runs,
            "oldest_pending_job_age_seconds": round(self.oldest_pending_job_age_seconds, 3)
            if self.oldest_pending_job_age_seconds is not None
            else None,
            "fresh": self.fresh,
        }


_HEALTH_SQL = """
SELECT
    m.merchant_id,
    (SELECT max(received_at) FROM raw_payloads p
        WHERE p.merchant_id = m.merchant_id) AS last_payload_at,
    (SELECT extract(epoch FROM (now() - min(c.updated_at)))
        FROM canonical_items c WHERE c.merchant_id = m.merchant_id)
        AS catalog_age_seconds,
    (SELECT count(*) FROM ingestion_jobs j
        JOIN raw_payloads p ON p.payload_id = j.payload_id
        WHERE p.merchant_id = m.merchant_id
          AND j.status IN ('pending', 'processing')) AS pending_jobs,
    (SELECT count(*) FROM dlq_records d
        WHERE d.merchant_id = m.merchant_id
          AND d.replayed_at IS NULL) AS open_dlq_records,
    (SELECT count(*) FROM dlq_records d
        WHERE d.merchant_id = m.merchant_id
          AND d.replayed_at IS NOT NULL) AS replayed_dlq_records,
    (SELECT count(*) FROM ingestion_runs r
        WHERE r.merchant_id = m.merchant_id
          AND r.status = 'blocked_pending_approval') AS blocked_runs,
    (SELECT extract(epoch FROM (now() - min(j.created_at)))
        FROM ingestion_jobs j
        JOIN raw_payloads p ON p.payload_id = j.payload_id
        WHERE p.merchant_id = m.merchant_id
          AND j.status IN ('pending', 'processing')) AS oldest_pending_job_age_seconds
FROM merchants m
ORDER BY m.merchant_id
"""


async def merchant_health(
    conn: asyncpg.Connection, *, max_age_seconds: float
) -> list[MerchantHealth]:
    """Health of every merchant: age of the OLDEST live row vs the budget.

    Using min(updated_at) (not max) means one stale item out of thousands
    still flags the merchant — freshness is a guarantee about the whole
    catalog, not its newest member.
    """
    rows = await conn.fetch(_HEALTH_SQL)
    health: list[MerchantHealth] = []
    for row in rows:
        age = row["catalog_age_seconds"]
        catalog_age = float(age) if age is not None else None
        open_dlq = int(row["open_dlq_records"])
        replayed_dlq = int(row["replayed_dlq_records"])
        oldest_pending = row["oldest_pending_job_age_seconds"]
        health.append(
            MerchantHealth(
                merchant_id=str(row["merchant_id"]),
                last_payload_at=row["last_payload_at"],
                catalog_age_seconds=catalog_age,
                pending_jobs=int(row["pending_jobs"]),
                dlq_records=open_dlq + replayed_dlq,
                fresh=catalog_age is not None and catalog_age <= max_age_seconds,
                open_dlq_records=open_dlq,
                replayed_dlq_records=replayed_dlq,
                blocked_runs=int(row["blocked_runs"]),
                oldest_pending_job_age_seconds=(
                    float(oldest_pending) if oldest_pending is not None else None
                ),
            )
        )
    return health


async def catalog_freshness_p95(conn: asyncpg.Connection) -> float:
    """p95 age of live catalog rows in seconds (0.0 when catalog is empty)."""
    value = await conn.fetchval(
        """
        SELECT coalesce(
            percentile_cont(0.95) WITHIN GROUP (
                ORDER BY extract(epoch FROM (now() - updated_at))
            ),
            0
        )
        FROM canonical_items
        """
    )
    return float(value)


__all__ = [
    "DEFAULT_MAX_AGE_SECONDS",
    "MerchantHealth",
    "catalog_freshness_p95",
    "merchant_health",
]
