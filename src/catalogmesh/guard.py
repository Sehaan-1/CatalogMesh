"""Shadow-mode pre-commit diff and the blast-radius circuit breaker.

Bulk/poll syncs never write live catalog directly: the worker stages validated
items into ``shadow_items`` (one row set per run), and only
:func:`finalize_run` decides what happens next —

- diff vs live within the merchant's :class:`BlastRadiusPolicy` → commit the
  shadow to ``canonical_items`` (watermark-guarded) and mark the run
  ``completed``,
- any rule tripped → run becomes ``blocked_pending_approval``, a structured
  alert is emitted, live stays untouched, and only the CLI
  (``catalogmesh approve|rollback --run-id``) can move the state forward.

The diff assumes bulk/poll syncs are FULL snapshots of a merchant's catalog:
items present live but absent from the shadow are counted as deactivated —
that is precisely what makes a truncated partner file detectable.
"""

import json
import logging
import math
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal

import asyncpg

from catalogmesh.metrics import CIRCUIT_BREAKER_TRIPS_TOTAL

logger = logging.getLogger(__name__)

STAGED_SOURCES: Final = ("poll", "csv")
BLOCKED_STATUS: Final = "blocked_pending_approval"
RUN_STATUSES: Final = (
    "running",
    "completed",
    "failed",
    BLOCKED_STATUS,
    "approved",
    "rolled_back",
)
DEFAULT_RUN_LIST_LIMIT: Final = 50


@dataclass(frozen=True)
class CatalogDiff:
    """Counts of one shadow-vs-live comparison; percentages in Python."""

    live_count: int
    shadow_count: int
    added_count: int
    modified_count: int
    deactivated_count: int
    zero_price_count: int
    max_price_ratio: float | None  # None: no comparable (old > 0) price pairs

    @property
    def deactivated_pct(self) -> float:
        if self.live_count == 0:
            return 0.0
        return 100.0 * self.deactivated_count / self.live_count

    @property
    def zero_price_pct(self) -> float:
        if self.shadow_count == 0:
            return 0.0
        return 100.0 * self.zero_price_count / self.shadow_count

    def as_dict(self) -> dict[str, Any]:
        return {
            "live_count": self.live_count,
            "shadow_count": self.shadow_count,
            "added_count": self.added_count,
            "modified_count": self.modified_count,
            "deactivated_count": self.deactivated_count,
            "deactivated_pct": round(self.deactivated_pct, 4),
            "zero_price_count": self.zero_price_count,
            "zero_price_pct": round(self.zero_price_pct, 4),
            "max_price_ratio": self.max_price_ratio,
        }


# Inclusive bounds per threshold: percentages are shares of a catalog, and a
# price-ratio ceiling below 1.0 would trip on price *decreases* too.
POLICY_RANGES: Final = {
    "max_deactivated_pct": (0.0, 100.0),
    "max_zero_price_pct": (0.0, 100.0),
    "max_price_ratio": (1.0, None),
}


def validate_threshold(field: str, value: float) -> float:
    """Return ``value`` if it is a legal threshold for ``field``."""
    try:
        low, high = POLICY_RANGES[field]
    except KeyError:
        raise ValueError(f"unknown policy threshold {field!r}") from None
    if not math.isfinite(value) or value < low or (high is not None and value > high):
        bound = f">= {low:g}" if high is None else f"between {low:g} and {high:g}"
        raise ValueError(f"{field} must be {bound}, got {value!r}")
    return float(value)


def validate_policy_thresholds(
    *,
    max_deactivated_pct: float | None = None,
    max_zero_price_pct: float | None = None,
    max_price_ratio: float | None = None,
) -> None:
    """Validate every supplied threshold; ``None`` means "leave unchanged"."""
    if max_deactivated_pct is not None:
        validate_threshold("max_deactivated_pct", max_deactivated_pct)
    if max_zero_price_pct is not None:
        validate_threshold("max_zero_price_pct", max_zero_price_pct)
    if max_price_ratio is not None:
        validate_threshold("max_price_ratio", max_price_ratio)


@dataclass(frozen=True)
class BlastRadiusPolicy:
    """Per-merchant publish thresholds; defaults are the tuned production values."""

    max_deactivated_pct: float = 25.0
    max_zero_price_pct: float = 5.0
    max_price_ratio: float = 3.0

    def __post_init__(self) -> None:
        validate_policy_thresholds(
            max_deactivated_pct=self.max_deactivated_pct,
            max_zero_price_pct=self.max_zero_price_pct,
            max_price_ratio=self.max_price_ratio,
        )

    def as_dict(self) -> dict[str, float]:
        return {
            "max_deactivated_pct": self.max_deactivated_pct,
            "max_zero_price_pct": self.max_zero_price_pct,
            "max_price_ratio": self.max_price_ratio,
        }


def validate_policy(policy: BlastRadiusPolicy) -> None:
    """Validate a fully-resolved policy (all three thresholds)."""
    validate_policy_thresholds(
        max_deactivated_pct=policy.max_deactivated_pct,
        max_zero_price_pct=policy.max_zero_price_pct,
        max_price_ratio=policy.max_price_ratio,
    )


DEFAULT_POLICY = BlastRadiusPolicy()

# Metric name of every rule the breaker can trip, for stable alert payloads.
TRIPPED_RULES = ("deactivated_pct", "zero_price_pct", "max_price_ratio")


@dataclass(frozen=True)
class PublishDecision:
    """Outcome of finalize/approve/rollback — returned and logged as JSON."""

    run_id: int
    status: Literal["completed", "blocked_pending_approval", "approved", "rolled_back"]
    diff: CatalogDiff | None
    tripped: tuple[str, ...]
    alert: dict[str, Any] | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "diff": self.diff.as_dict() if self.diff else None,
            "tripped": list(self.tripped),
            "alert": self.alert,
        }


@dataclass(frozen=True)
class RunSummary:
    """One inbox row: enough context to pick a run, nothing to decode."""

    run_id: int
    merchant_id: str
    source: str
    status: str
    started_at: datetime
    staged_count: int
    live_count: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "merchant_id": self.merchant_id,
            "source": self.source,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "staged_count": self.staged_count,
            "live_count": self.live_count,
        }


@dataclass(frozen=True)
class RuleBreach:
    """One policy rule evaluated against the diff, tripped or not."""

    rule: str
    observed: float | None
    threshold: float
    tripped: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "observed": self.observed,
            "threshold": self.threshold,
            "tripped": self.tripped,
        }


@dataclass(frozen=True)
class RunInspection:
    """A run's state plus the pre-approval diff preview and rule verdicts."""

    run_id: int
    merchant_id: str
    source: str
    status: str
    started_at: datetime
    finished_at: datetime | None
    diff: CatalogDiff | None
    policy: BlastRadiusPolicy
    rules: tuple[RuleBreach, ...]

    @property
    def tripped(self) -> tuple[str, ...]:
        return tuple(rule.rule for rule in self.rules if rule.tripped)

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "merchant_id": self.merchant_id,
            "source": self.source,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "diff": self.diff.as_dict() if self.diff else None,
            "policy": self.policy.as_dict(),
            "rules": [rule.as_dict() for rule in self.rules],
            "tripped": list(self.tripped),
        }


# Price extraction shared by zero-price and ratio metrics: the three verticals
# name their money field differently (price / unit_price / price_per_kg), and
# supermarket v2 makes unit_price XOR price_per_kg mandatory. Values reaching
# this SQL are contract-validated, so the numeric cast cannot fail.
_PRICE_SQL = (
    "COALESCE((item->>'price')::numeric, (item->>'unit_price')::numeric, "
    "(item->>'price_per_kg')::numeric)"
)
_PRICE_OLD = _PRICE_SQL.replace("item->", "old_item->")
_PRICE_NEW = _PRICE_SQL.replace("item->", "new_item->")

_DIFF_SQL = f"""
WITH live AS (
    SELECT item_key, item FROM canonical_items WHERE merchant_id = $1
),
staged AS (
    SELECT item_key, item FROM shadow_items
    WHERE run_id = $2 AND merchant_id = $1
),
pairs AS (
    SELECT s.item_key, s.item AS new_item, l.item AS old_item
    FROM staged s JOIN live l USING (item_key)
)
SELECT
    (SELECT count(*) FROM live) AS live_count,
    (SELECT count(*) FROM staged) AS shadow_count,
    (SELECT count(*) FROM staged s
        LEFT JOIN live l USING (item_key) WHERE l.item_key IS NULL) AS added_count,
    (SELECT count(*) FROM pairs
        WHERE new_item IS DISTINCT FROM old_item) AS modified_count,
    (SELECT count(*) FROM live l
        LEFT JOIN staged s USING (item_key) WHERE s.item_key IS NULL)
        AS deactivated_count,
    (SELECT count(*) FROM staged
        WHERE {_PRICE_SQL} = 0) AS zero_price_count,
    (SELECT max({_PRICE_NEW} / {_PRICE_OLD}) FROM pairs
        WHERE new_item IS DISTINCT FROM old_item
          AND {_PRICE_OLD} > 0 AND {_PRICE_NEW} IS NOT NULL
          AND {_PRICE_OLD} IS NOT NULL) AS max_price_ratio
"""


async def compute_diff(conn: asyncpg.Connection, *, run_id: int, merchant_id: str) -> CatalogDiff:
    """Compare the run's shadow against the live catalog in one statement."""
    row = await conn.fetchrow(_DIFF_SQL, merchant_id, run_id)
    ratio = row["max_price_ratio"]
    return CatalogDiff(
        live_count=int(row["live_count"]),
        shadow_count=int(row["shadow_count"]),
        added_count=int(row["added_count"]),
        modified_count=int(row["modified_count"]),
        deactivated_count=int(row["deactivated_count"]),
        zero_price_count=int(row["zero_price_count"]),
        max_price_ratio=float(ratio) if ratio is not None else None,
    )


async def list_runs(
    conn: asyncpg.Connection,
    *,
    status: str | None = BLOCKED_STATUS,
    limit: int = DEFAULT_RUN_LIST_LIMIT,
) -> list[RunSummary]:
    """The runs inbox, newest first; ``status=None`` lists every state.

    Counts are of what is staged *right now* and what the merchant has live,
    so a blocked run shows exactly what an approval would change.
    """
    rows = await conn.fetch(
        """
        SELECT r.run_id, r.merchant_id, r.source, r.status, r.started_at,
               (SELECT count(*) FROM shadow_items s
                 WHERE s.run_id = r.run_id) AS staged_count,
               (SELECT count(*) FROM canonical_items c
                 WHERE c.merchant_id = r.merchant_id) AS live_count
        FROM ingestion_runs r
        WHERE ($1::text IS NULL OR r.status = $1)
        ORDER BY r.started_at DESC, r.run_id DESC
        LIMIT $2
        """,
        status,
        limit,
    )
    return [
        RunSummary(
            run_id=int(row["run_id"]),
            merchant_id=str(row["merchant_id"]),
            source=str(row["source"]),
            status=str(row["status"]),
            started_at=row["started_at"],
            staged_count=int(row["staged_count"]),
            live_count=int(row["live_count"]),
        )
        for row in rows
    ]


async def get_policy(conn: asyncpg.Connection, merchant_id: str) -> BlastRadiusPolicy:
    """The merchant's policy row, or the defaults when none is configured."""
    row = await conn.fetchrow(
        """
        SELECT max_deactivated_pct, max_zero_price_pct, max_price_ratio
        FROM blast_radius_policies WHERE merchant_id = $1
        """,
        merchant_id,
    )
    if row is None:
        return DEFAULT_POLICY
    return BlastRadiusPolicy(
        max_deactivated_pct=float(row["max_deactivated_pct"]),
        max_zero_price_pct=float(row["max_zero_price_pct"]),
        max_price_ratio=float(row["max_price_ratio"]),
    )


async def set_policy(
    conn: asyncpg.Connection,
    merchant_id: str,
    *,
    max_deactivated_pct: float | None = None,
    max_zero_price_pct: float | None = None,
    max_price_ratio: float | None = None,
) -> BlastRadiusPolicy:
    """Insert-or-update the merchant's thresholds (on-call tooling / tests)."""
    validate_policy_thresholds(
        max_deactivated_pct=max_deactivated_pct,
        max_zero_price_pct=max_zero_price_pct,
        max_price_ratio=max_price_ratio,
    )
    current = await get_policy(conn, merchant_id)
    effective = BlastRadiusPolicy(
        max_deactivated_pct=(
            max_deactivated_pct if max_deactivated_pct is not None else current.max_deactivated_pct
        ),
        max_zero_price_pct=(
            max_zero_price_pct if max_zero_price_pct is not None else current.max_zero_price_pct
        ),
        max_price_ratio=(
            max_price_ratio if max_price_ratio is not None else current.max_price_ratio
        ),
    )
    await conn.execute(
        """
        INSERT INTO blast_radius_policies (
            merchant_id, max_deactivated_pct, max_zero_price_pct, max_price_ratio
        )
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (merchant_id) DO UPDATE
        SET max_deactivated_pct = EXCLUDED.max_deactivated_pct,
            max_zero_price_pct  = EXCLUDED.max_zero_price_pct,
            max_price_ratio     = EXCLUDED.max_price_ratio,
            updated_at          = now()
        """,
        merchant_id,
        effective.max_deactivated_pct,
        effective.max_zero_price_pct,
        effective.max_price_ratio,
    )
    return effective


def evaluate_rules(diff: CatalogDiff, policy: BlastRadiusPolicy) -> tuple[RuleBreach, ...]:
    """Every rule with its observed value, threshold, and verdict."""
    return (
        RuleBreach(
            rule="deactivated_pct",
            observed=diff.deactivated_pct,
            threshold=policy.max_deactivated_pct,
            tripped=diff.deactivated_pct > policy.max_deactivated_pct,
        ),
        RuleBreach(
            rule="zero_price_pct",
            observed=diff.zero_price_pct,
            threshold=policy.max_zero_price_pct,
            tripped=diff.zero_price_pct > policy.max_zero_price_pct,
        ),
        RuleBreach(
            rule="max_price_ratio",
            observed=diff.max_price_ratio,
            threshold=policy.max_price_ratio,
            tripped=(
                diff.max_price_ratio is not None and diff.max_price_ratio > policy.max_price_ratio
            ),
        ),
    )


def evaluate_policy(diff: CatalogDiff, policy: BlastRadiusPolicy) -> tuple[str, ...]:
    """Names of every rule strictly exceeded by the diff (empty = safe)."""
    return tuple(breach.rule for breach in evaluate_rules(diff, policy) if breach.tripped)


async def inspect_run(conn: asyncpg.Connection, *, run_id: int) -> RunInspection:
    """One run with its policy and, while blocked, the full diff preview.

    The preview recomputes the same diff the breaker evaluated, so the
    operator sees exactly what approve would publish and which rules tripped.
    """
    row = await conn.fetchrow(
        """
        SELECT merchant_id, source, status, started_at, finished_at
        FROM ingestion_runs WHERE run_id = $1
        """,
        run_id,
    )
    if row is None:
        raise ValueError(f"unknown run {run_id}")
    merchant_id = str(row["merchant_id"])
    status = str(row["status"])
    policy = await get_policy(conn, merchant_id)
    diff: CatalogDiff | None = None
    rules: tuple[RuleBreach, ...] = ()
    if status == BLOCKED_STATUS:
        # Shadow rows are still present: this is the pending publish.
        diff = await compute_diff(conn, run_id=run_id, merchant_id=merchant_id)
        rules = evaluate_rules(diff, policy)
    return RunInspection(
        run_id=run_id,
        merchant_id=merchant_id,
        source=str(row["source"]),
        status=status,
        started_at=row["started_at"],
        finished_at=row["finished_at"],
        diff=diff,
        policy=policy,
        rules=rules,
    )


def build_alert(
    *,
    run_id: int,
    merchant_id: str,
    diff: CatalogDiff,
    policy: BlastRadiusPolicy,
    tripped: tuple[str, ...],
) -> dict[str, Any]:
    """Structured payload emitted when the breaker trips."""
    return {
        "event": "blast_radius_blocked",
        "run_id": run_id,
        "merchant_id": merchant_id,
        "tripped": list(tripped),
        "diff": diff.as_dict(),
        "policy": policy.as_dict(),
        "action_required": (
            f"catalogmesh approve --run-id {run_id} | catalogmesh rollback --run-id {run_id}"
        ),
    }


async def _load_run(conn: asyncpg.Connection, run_id: int) -> asyncpg.Record:
    """Load the run and lock it — concurrent finalize/approve/rollback
    serialize on this row instead of racing on the state transition."""
    row = await conn.fetchrow(
        """
        SELECT merchant_id, source, status
        FROM ingestion_runs WHERE run_id = $1
        FOR UPDATE
        """,
        run_id,
    )
    if row is None:
        raise ValueError(f"unknown run {run_id}")
    return row


async def _assert_run_drained(conn: asyncpg.Connection, run_id: int) -> None:
    unfinished = await conn.fetchval(
        """
        SELECT count(*) FROM ingestion_jobs j
        JOIN raw_payloads p ON p.payload_id = j.payload_id
        WHERE p.run_id = $1 AND j.status IN ('pending', 'processing')
        """,
        run_id,
    )
    if unfinished:
        raise ValueError(
            f"run {run_id} still has {unfinished} unfinished job(s); "
            "drain the worker before finalizing"
        )


async def _commit_shadow_to_live(conn: asyncpg.Connection, run_id: int) -> None:
    """Publish staged rows with the watermark guard (single statement)."""
    await conn.execute(
        """
        INSERT INTO canonical_items (
            merchant_id, item_key, contract_version, item, source_updated_at
        )
        SELECT merchant_id, item_key, contract_version, item, source_updated_at
        FROM shadow_items WHERE run_id = $1
        ON CONFLICT (merchant_id, item_key) DO UPDATE
        SET item              = EXCLUDED.item,
            contract_version   = EXCLUDED.contract_version,
            source_updated_at  = EXCLUDED.source_updated_at,
            updated_at         = now()
        WHERE EXCLUDED.source_updated_at >= canonical_items.source_updated_at
        """,
        run_id,
    )


async def finalize_run(conn: asyncpg.Connection, *, run_id: int) -> PublishDecision:
    """Evaluate a drained bulk/poll run: publish or block — one transaction.

    Only applies to staged sources (poll/csv); webhook runs bypass the gate
    (single events are already watermark-guarded at apply time).
    """
    async with conn.transaction():
        run = await _load_run(conn, run_id)
        if run["source"] not in STAGED_SOURCES:
            raise ValueError(f"finalize applies to bulk/poll runs only, got {run['source']!r}")
        if run["status"] != "running":
            raise ValueError(f"run {run_id} is {run['status']!r}, not 'running'")
        await _assert_run_drained(conn, run_id)

        merchant_id = str(run["merchant_id"])
        diff = await compute_diff(conn, run_id=run_id, merchant_id=merchant_id)
        policy = await get_policy(conn, merchant_id)
        tripped = evaluate_policy(diff, policy)

        if not tripped:
            await _commit_shadow_to_live(conn, run_id)
            await conn.execute("DELETE FROM shadow_items WHERE run_id = $1", run_id)
            await conn.execute(
                """
                UPDATE ingestion_runs
                SET status = 'completed', finished_at = now()
                WHERE run_id = $1 AND status = 'running'
                """,
                run_id,
            )
            decision = PublishDecision(
                run_id=run_id,
                status="completed",
                diff=diff,
                tripped=(),
                alert=None,
            )
        else:
            alert = build_alert(
                run_id=run_id,
                merchant_id=merchant_id,
                diff=diff,
                policy=policy,
                tripped=tripped,
            )
            await conn.execute(
                "UPDATE ingestion_runs SET status = $2 WHERE run_id = $1",
                run_id,
                BLOCKED_STATUS,
            )
            # Shadow rows stay: they are what an approval would publish.
            CIRCUIT_BREAKER_TRIPS_TOTAL.inc()
            logger.warning("blast radius tripped: %s", json.dumps(alert, sort_keys=True))
            decision = PublishDecision(
                run_id=run_id,
                status=BLOCKED_STATUS,
                diff=diff,
                tripped=tripped,
                alert=alert,
            )
    return decision


async def approve_run(conn: asyncpg.Connection, *, run_id: int) -> PublishDecision:
    """On-call approval: commit the blocked shadow to live, atomically."""
    async with conn.transaction():
        run = await _load_run(conn, run_id)
        if run["status"] != BLOCKED_STATUS:
            raise ValueError(f"run {run_id} is {run['status']!r}, not {BLOCKED_STATUS!r}")
        merchant_id = str(run["merchant_id"])
        # Snapshot what is being approved before the shadow disappears.
        diff = await compute_diff(conn, run_id=run_id, merchant_id=merchant_id)
        await _commit_shadow_to_live(conn, run_id)
        await conn.execute("DELETE FROM shadow_items WHERE run_id = $1", run_id)
        await conn.execute(
            """
            UPDATE ingestion_runs
            SET status = 'approved', finished_at = now()
            WHERE run_id = $1 AND status = $2
            """,
            run_id,
            BLOCKED_STATUS,
        )
    return PublishDecision(run_id=run_id, status="approved", diff=diff, tripped=(), alert=None)


async def rollback_run(conn: asyncpg.Connection, *, run_id: int) -> PublishDecision:
    """On-call rollback: discard the staged sync, live was never touched."""
    async with conn.transaction():
        run = await _load_run(conn, run_id)
        if run["status"] != BLOCKED_STATUS:
            raise ValueError(f"run {run_id} is {run['status']!r}, not {BLOCKED_STATUS!r}")
        await conn.execute("DELETE FROM shadow_items WHERE run_id = $1", run_id)
        await conn.execute(
            """
            UPDATE ingestion_runs
            SET status = 'rolled_back', finished_at = now()
            WHERE run_id = $1 AND status = $2
            """,
            run_id,
            BLOCKED_STATUS,
        )
    return PublishDecision(run_id=run_id, status="rolled_back", diff=None, tripped=(), alert=None)
