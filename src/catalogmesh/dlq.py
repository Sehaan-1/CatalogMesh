"""On-call DLQ tooling: typed listing and replay from the immutable raw log.

Replay is SYNCHRONOUS (My Planning 011): every dlq'd payload of a run is
re-validated and re-applied in-process — no job re-queue, no worker wait —
because the whole point is "the adapter/contract was fixed, reprocess what we
already accepted without asking the partner to re-send". Successful replays
stamp ``dlq_records.replayed_at``; still-invalid and stale payloads stay
open for the next attempt.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import asyncpg
from pydantic import ValidationError

from catalogmesh.contracts import LATEST_VERSION, UpcastError, item_key, upcast_to_latest
from catalogmesh.db.repo import DlqErrorType, upsert_canonical


@dataclass(frozen=True)
class DlqRecord:
    dlq_id: int
    payload_id: int
    merchant_id: str
    error_type: str
    error_detail: str
    created_at: datetime
    replayed_at: datetime | None

    def as_dict(self) -> dict[str, object]:
        return {
            "dlq_id": self.dlq_id,
            "payload_id": self.payload_id,
            "merchant_id": self.merchant_id,
            "error_type": self.error_type,
            "error_detail": self.error_detail,
            "created_at": self.created_at.isoformat(),
            "replayed_at": self.replayed_at.isoformat() if self.replayed_at else None,
        }


async def list_dlq(
    conn: asyncpg.Connection,
    *,
    merchant_id: str | None = None,
    error_type: DlqErrorType | None = None,
    open_only: bool = False,
    run_id: int | None = None,
    limit: int = 50,
) -> list[DlqRecord]:
    """Filtered, newest-first DLQ listing for on-call triage.

    ``open_only`` restricts to records not yet replayed
    (``replayed_at IS NULL``) — the failures still needing attention.
    ``run_id`` restricts to payloads ingested by one run (via
    ``raw_payloads``), so a run can be selected for replay.
    """
    clauses: list[str] = []
    params: list[object] = []
    if merchant_id is not None:
        params.append(merchant_id)
        clauses.append(f"d.merchant_id = ${len(params)}")
    if error_type is not None:
        params.append(error_type.value)
        clauses.append(f"d.error_type = ${len(params)}")
    if open_only:
        clauses.append("d.replayed_at IS NULL")
    join = ""
    if run_id is not None:
        params.append(run_id)
        clauses.append(f"p.run_id = ${len(params)}")
        join = "JOIN raw_payloads p ON p.payload_id = d.payload_id"
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)
    rows = await conn.fetch(
        f"""
        SELECT d.dlq_id, d.payload_id, d.merchant_id, d.error_type,
               d.error_detail, d.created_at, d.replayed_at
        FROM dlq_records d
        {join}
        {where}
        ORDER BY d.dlq_id DESC
        LIMIT ${len(params)}
        """,
        *params,
    )
    return [
        DlqRecord(
            dlq_id=int(row["dlq_id"]),
            payload_id=int(row["payload_id"]),
            merchant_id=str(row["merchant_id"]),
            error_type=str(row["error_type"]),
            error_detail=str(row["error_detail"]),
            created_at=row["created_at"],
            replayed_at=row["replayed_at"],
        )
        for row in rows
    ]


ReplayResult = Literal["replayed", "still_invalid", "stale", "planned"]


@dataclass(frozen=True)
class ReplayOutcome:
    payload_id: int
    error_types: tuple[str, ...]
    result: ReplayResult
    detail: str


@dataclass(frozen=True)
class ReplayReport:
    run_id: int
    dry_run: bool
    outcomes: tuple[ReplayOutcome, ...]

    @property
    def counts(self) -> dict[str, int]:
        counts = {"replayed": 0, "still_invalid": 0, "stale": 0, "planned": 0}
        for outcome in self.outcomes:
            counts[outcome.result] += 1
        return counts

    def as_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "dry_run": self.dry_run,
            "counts": self.counts,
            "outcomes": [
                {
                    "payload_id": outcome.payload_id,
                    "error_types": list(outcome.error_types),
                    "result": outcome.result,
                    "detail": outcome.detail,
                }
                for outcome in self.outcomes
            ],
        }


async def _candidates(conn: asyncpg.Connection, run_id: int) -> Sequence[asyncpg.Record]:
    """Open (not yet replayed) dlq'd payloads of a run, oldest first."""
    rows: list[asyncpg.Record] = await conn.fetch(
        """
        SELECT p.payload_id, p.vertical, p.contract_version, p.payload,
               p.source_updated_at, p.merchant_id,
               array_agg(d.error_type ORDER BY d.dlq_id) AS error_types
        FROM dlq_records d
        JOIN raw_payloads p ON p.payload_id = d.payload_id
        WHERE p.run_id = $1 AND d.replayed_at IS NULL
        GROUP BY p.payload_id
        ORDER BY p.payload_id
        """,
        run_id,
    )
    return rows


async def replay_run(
    conn: asyncpg.Connection, *, run_id: int, dry_run: bool = False
) -> ReplayReport:
    """Reprocess every open dlq'd payload of ``run_id`` from raw_payloads.

    Dry-run plans the same candidate set without writing anything.
    """
    candidates = await _candidates(conn, run_id)
    outcomes: list[ReplayOutcome] = []

    if dry_run:
        for row in candidates:
            outcomes.append(
                ReplayOutcome(
                    payload_id=int(row["payload_id"]),
                    error_types=tuple(row["error_types"]),
                    result="planned",
                    detail="would re-validate from raw_payloads",
                )
            )
        return ReplayReport(run_id=run_id, dry_run=True, outcomes=tuple(outcomes))

    for row in candidates:
        payload_id = int(row["payload_id"])
        error_types = tuple(row["error_types"])
        # One transaction per payload: either the canonical upsert AND the
        # replayed_at stamp land together, or nothing does.
        async with conn.transaction():
            try:
                model = upcast_to_latest(
                    str(row["vertical"]),
                    row["payload"],
                    from_version=int(row["contract_version"]),
                )
                key = item_key(model)
            except (ValidationError, UpcastError) as exc:
                outcomes.append(
                    ReplayOutcome(
                        payload_id=payload_id,
                        error_types=error_types,
                        result="still_invalid",
                        detail=str(exc).splitlines()[0][:300],
                    )
                )
                continue

            applied = await upsert_canonical(
                conn,
                merchant_id=str(row["merchant_id"]),
                item_key=key,
                contract_version=LATEST_VERSION,
                item=model.model_dump(mode="json"),
                source_updated_at=row["source_updated_at"],
            )
            if applied:
                await conn.execute(
                    "UPDATE dlq_records SET replayed_at = now() "
                    "WHERE payload_id = $1 AND replayed_at IS NULL",
                    payload_id,
                )
                outcomes.append(
                    ReplayOutcome(
                        payload_id=payload_id,
                        error_types=error_types,
                        result="replayed",
                        detail=f"applied as {key!r}",
                    )
                )
            else:
                outcomes.append(
                    ReplayOutcome(
                        payload_id=payload_id,
                        error_types=error_types,
                        result="stale",
                        detail="older than the live watermark; left untouched",
                    )
                )
    return ReplayReport(run_id=run_id, dry_run=False, outcomes=tuple(outcomes))


__all__ = [
    "DlqRecord",
    "ReplayOutcome",
    "ReplayReport",
    "list_dlq",
    "replay_run",
]
