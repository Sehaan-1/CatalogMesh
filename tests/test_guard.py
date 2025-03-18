"""Blast-radius gate: shadow staging, pre-commit diff metrics, policy
tripping, and the never-touch-live guarantee for dangerous syncs."""

import pytest

from catalogmesh.db.repo import (
    start_run,
    upsert_canonical,
    upsert_shadow,
)
from catalogmesh.guard import (
    DEFAULT_POLICY,
    CatalogDiff,
    approve_run,
    compute_diff,
    evaluate_policy,
    finalize_run,
    rollback_run,
    set_policy,
)
from catalogmesh.transports import CsvIngestor
from catalogmesh.worker import run_worker
from tests.conftest import seed_merchant, ts
from tests.test_csv_ingestor import good_row, write_csv

MERCHANT = "m-super"


async def _publish_baseline(
    pool, tmp_path, *, count: int, price: str = "2.00", name: str = "base.csv"
) -> int:
    """Run a clean CSV sync end-to-end and return its (completed) run_id."""
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    path = tmp_path / name
    write_csv(path, _rows(range(count), price=price, gen=0))
    await CsvIngestor(pool=pool, merchant_id=MERCHANT).ingest_file(path)
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    async with pool.acquire() as conn:
        run_id = await conn.fetchval(
            "SELECT run_id FROM ingestion_runs WHERE source = 'csv' ORDER BY run_id"
        )
        decision = await finalize_run(conn, run_id=run_id)
    assert decision.status == "completed"
    return int(run_id)


def _rows(indices, *, price: str = "2.00", gen: int = 1) -> list[dict[str, str]]:
    """Build sync rows that are NEW events versus the baseline (gen=0).

    Content-hash idempotency drops byte-identical re-uploads — a real second
    export always carries moved stock, which is what gen encodes here.
    """
    return [
        {**good_row(i), "unit_price": price, "stock_count": str(gen * 1000 + i)} for i in indices
    ]


async def _sync_file(pool, tmp_path, rows, name: str):
    path = tmp_path / name
    write_csv(path, rows)
    report = await CsvIngestor(pool=pool, merchant_id=MERCHANT).ingest_file(path)
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    async with pool.acquire() as conn:
        run_id = await conn.fetchval(
            "SELECT run_id FROM ingestion_runs WHERE source = 'csv' ORDER BY run_id DESC"
        )
        decision = await finalize_run(conn, run_id=run_id)
    return int(run_id), decision, report


async def _live_prices(pool) -> dict[str, str]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT item_key, item->>'unit_price' AS price FROM canonical_items"
        )
    return {row["item_key"]: row["price"] for row in rows}


async def _count(conn, table: str) -> int:
    return int(await conn.fetchval(f"SELECT count(*) FROM {table}"))


# ---------------------------------------------------------------------------
# diff metrics
# ---------------------------------------------------------------------------


async def test_diff_metrics_are_exact(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        # live: k0 identical, k1 modified (2 -> 10), k2 deactivated, k3 zero-ish
        for key, price in [("k0", "2.00"), ("k1", "2.00"), ("k2", "5.00"), ("k3", "7.00")]:
            await upsert_canonical(
                conn,
                merchant_id=MERCHANT,
                item_key=key,
                contract_version=2,
                item={"sku": key, "unit_price": price},
                source_updated_at=ts(9),
            )
        run_id = await start_run(conn, merchant_id=MERCHANT, source="csv")
        # shadow: k0 same, k1 10.00 (10x... wait 5x), k3 -> 0, k4 added
        staged = [
            ("k0", "2.00"),
            ("k1", "10.00"),  # 5.0x ratio
            ("k3", "0.00"),  # zero price
            ("k4", "1.00"),  # added
        ]
        for key, price in staged:
            await upsert_shadow(
                conn,
                run_id=run_id,
                merchant_id=MERCHANT,
                item_key=key,
                contract_version=2,
                item={"sku": key, "unit_price": price},
                source_updated_at=ts(12),
            )
        diff = await compute_diff(conn, run_id=run_id, merchant_id=MERCHANT)

    assert diff.live_count == 4
    assert diff.shadow_count == 4
    assert diff.added_count == 1  # k4
    assert diff.modified_count == 2  # k1 price, k3 -> zero
    assert diff.deactivated_count == 1  # k2 vanished
    assert diff.deactivated_pct == 25.0  # exactly at default policy boundary
    assert diff.zero_price_count == 1
    assert diff.zero_price_pct == 25.0
    assert diff.max_price_ratio == pytest.approx(5.0)


async def test_policy_evaluation_boundaries() -> None:
    at_boundary = CatalogDiff(
        live_count=100,
        shadow_count=75,
        added_count=0,
        modified_count=0,
        deactivated_count=25,
        zero_price_count=0,
        max_price_ratio=3.0,
    )
    # strictly-greater semantics: exactly at the limits passes
    assert evaluate_policy(at_boundary, DEFAULT_POLICY) == ()
    over = CatalogDiff(
        live_count=100,
        shadow_count=74,
        added_count=0,
        modified_count=0,
        deactivated_count=26,
        zero_price_count=4,  # 4/74 = 5.4% > 5% policy
        max_price_ratio=3.01,
    )
    assert evaluate_policy(over, DEFAULT_POLICY) == (
        "deactivated_pct",
        "zero_price_pct",
        "max_price_ratio",
    )
    no_prices = CatalogDiff(
        live_count=10,
        shadow_count=10,
        added_count=0,
        modified_count=0,
        deactivated_count=0,
        zero_price_count=0,
        max_price_ratio=None,
    )
    assert evaluate_policy(no_prices, DEFAULT_POLICY) == ()


# ---------------------------------------------------------------------------
# done-when: dangerous syncs are blocked before touching live
# ---------------------------------------------------------------------------


async def test_truncated_csv_40pct_wipeout_blocked_before_live(pool, tmp_path) -> None:
    """A partner file missing 40% of the catalog must never reach live state."""
    await _publish_baseline(pool, tmp_path, count=10)
    before = await _live_prices(pool)
    assert len(before) == 10

    truncated = _rows(range(6), gen=1)  # 4 of 10 live items missing -> 40%
    run_id, decision, _ = await _sync_file(pool, tmp_path, truncated, "truncated.csv")

    assert decision.status == "blocked_pending_approval"
    assert "deactivated_pct" in decision.tripped
    assert decision.diff is not None
    assert decision.diff.deactivated_pct == pytest.approx(40.0)
    assert decision.diff.deactivated_count == 4

    # structured alert payload
    alert = decision.alert
    assert alert is not None
    assert alert["event"] == "blast_radius_blocked"
    assert alert["run_id"] == run_id
    assert alert["tripped"] == ["deactivated_pct"]
    assert f"catalogmesh approve --run-id {run_id}" in alert["action_required"]
    assert alert["diff"]["deactivated_pct"] == pytest.approx(40.0)
    assert alert["policy"]["max_deactivated_pct"] == 25.0

    # live untouched, shadow kept for the on-call decision
    assert await _live_prices(pool) == before
    async with pool.acquire() as conn:
        assert await _count(conn, "shadow_items") == 6
        status = await conn.fetchval("SELECT status FROM ingestion_runs WHERE run_id = $1", run_id)
    assert status == "blocked_pending_approval"


async def test_decimal_shift_10x_price_spike_blocked_before_live(pool, tmp_path) -> None:
    """A decimal-shift bug (2.00 -> 20.00 on every item) must trip the spike rule."""
    await _publish_baseline(pool, tmp_path, count=10)
    before = await _live_prices(pool)

    shifted = _rows(range(10), price="20.00", gen=1)
    run_id, decision, _ = await _sync_file(pool, tmp_path, shifted, "shifted.csv")

    assert decision.status == "blocked_pending_approval"
    assert decision.tripped == ("max_price_ratio",)
    assert decision.diff is not None
    assert decision.diff.max_price_ratio == pytest.approx(10.0)
    assert decision.diff.deactivated_pct == 0.0  # nothing missing — only wrong

    assert await _live_prices(pool) == before  # every price still 2.00
    async with pool.acquire() as conn:
        assert await _count(conn, "shadow_items") == 10  # staged, not published


async def test_clean_sync_publishes_and_completes(pool, tmp_path) -> None:
    await _publish_baseline(pool, tmp_path, count=10)

    # 9 stock-moved + 1 repriced (1.25x) + 1 new item: well within policy
    rows = _rows(range(9), gen=1)
    rows.append({**_rows([9], price="2.50", gen=1)[0]})
    rows.append({**_rows([99], price="3.00", gen=1)[0]})
    run_id, decision, _ = await _sync_file(pool, tmp_path, rows, "clean.csv")

    assert decision.status == "completed"
    assert decision.tripped == ()
    prices = await _live_prices(pool)
    assert len(prices) == 11  # the new SKU-99 joined the catalog
    assert prices["SKU-9"] == "2.50"
    async with pool.acquire() as conn:
        assert await _count(conn, "shadow_items") == 0  # consumed by publish
        status = await conn.fetchval("SELECT status FROM ingestion_runs WHERE run_id = $1", run_id)
    assert status == "completed"


async def test_zero_price_majority_blocks(pool, tmp_path) -> None:
    await _publish_baseline(pool, tmp_path, count=10)
    # 1 of 10 zeros = 10% > 5% default policy
    rows = _rows(range(10), gen=1)
    rows[0] = {**rows[0], "unit_price": "0"}
    _, decision, _ = await _sync_file(pool, tmp_path, rows, "zeros.csv")

    assert decision.status == "blocked_pending_approval"
    assert decision.tripped == ("zero_price_pct",)
    assert decision.diff is not None
    assert decision.diff.zero_price_pct == pytest.approx(10.0)


async def test_per_merchant_policy_override_applies(pool, tmp_path) -> None:
    await _publish_baseline(pool, tmp_path, count=10)
    async with pool.acquire() as conn:
        await set_policy(conn, MERCHANT, max_deactivated_pct=10.0)

    # 20% wipeout: passes the default 25% but trips this merchant's 10%
    rows = _rows(range(8), gen=1)
    _, decision, _ = await _sync_file(pool, tmp_path, rows, "partial.csv")

    assert decision.status == "blocked_pending_approval"
    assert decision.tripped == ("deactivated_pct",)
    assert decision.diff is not None
    assert decision.diff.deactivated_pct == pytest.approx(20.0)


async def test_finalize_rejects_unfinished_jobs(pool, tmp_path) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id=MERCHANT, source="csv")
        from catalogmesh.db.repo import enqueue_payload

        await enqueue_payload(
            conn,
            merchant_id=MERCHANT,
            payload={"sku": "X"},
            idempotency_key="unfinished-1",
            source_updated_at=ts(12),
            run_id=run_id,
        )
        with pytest.raises(ValueError, match="unfinished"):
            await finalize_run(conn, run_id=run_id)


async def test_finalize_rejects_non_staged_runs(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id=MERCHANT, source="webhook")
        with pytest.raises(ValueError, match="bulk/poll"):
            await finalize_run(conn, run_id=run_id)


async def test_poll_run_stages_then_publishes(pool, tmp_path) -> None:
    """The poll source stages too — live only moves at finalize."""
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id=MERCHANT, source="poll")
        from catalogmesh.db.repo import enqueue_payload

        await enqueue_payload(
            conn,
            merchant_id=MERCHANT,
            payload={
                "sku": "P1",
                "name": "Polled",
                "gtin": "4006381333931",
                "unit_price": "4.00",
                "stock_count": 5,
            },
            idempotency_key="poll-1",
            source_updated_at=ts(12),
            contract_version=2,
            run_id=run_id,
        )
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    async with pool.acquire() as conn:
        assert await _count(conn, "shadow_items") == 1  # staged, not live
        assert await _count(conn, "canonical_items") == 0
        decision = await finalize_run(conn, run_id=run_id)
        assert await _count(conn, "canonical_items") == 1  # published
        assert await _count(conn, "shadow_items") == 0
    assert decision.status == "completed"


# ---------------------------------------------------------------------------
# approve / rollback state machine
# ---------------------------------------------------------------------------


async def _blocked_run_with_shadow(pool) -> int:
    """Live k0..k3 @2.00; a CSV run staged only k0@9.00 (75% wipeout) and
    was blocked by finalize — no jobs involved."""
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        for index in range(4):
            key = f"k{index}"
            await upsert_canonical(
                conn,
                merchant_id=MERCHANT,
                item_key=key,
                contract_version=2,
                item={"sku": key, "unit_price": "2.00"},
                source_updated_at=ts(9),
            )
        run_id = await start_run(conn, merchant_id=MERCHANT, source="csv")
        await upsert_shadow(
            conn,
            run_id=run_id,
            merchant_id=MERCHANT,
            item_key="k0",
            contract_version=2,
            item={"sku": "k0", "unit_price": "9.00"},
            source_updated_at=ts(12),
        )
        decision = await finalize_run(conn, run_id=run_id)
    assert decision.status == "blocked_pending_approval"
    return int(run_id)


async def test_approve_commits_shadow_to_live(pool) -> None:
    run_id = await _blocked_run_with_shadow(pool)
    async with pool.acquire() as conn:
        decision = await approve_run(conn, run_id=run_id)
        prices = {
            r["item_key"]: r["price"]
            for r in await conn.fetch(
                "SELECT item_key, item->>'unit_price' AS price FROM canonical_items"
            )
        }
        shadow = await _count(conn, "shadow_items")
        status = await conn.fetchval("SELECT status FROM ingestion_runs WHERE run_id = $1", run_id)
    assert decision.status == "approved"
    assert decision.diff is not None  # snapshot of what was approved
    assert prices["k0"] == "9.00"  # the staged change landed...
    assert prices["k1"] == "2.00"  # ...and nothing else moved
    assert len(prices) == 4
    assert shadow == 0
    assert status == "approved"


async def test_rollback_discards_shadow_without_touching_live(pool) -> None:
    run_id = await _blocked_run_with_shadow(pool)
    async with pool.acquire() as conn:
        decision = await rollback_run(conn, run_id=run_id)
        prices = {
            r["item_key"]: r["price"]
            for r in await conn.fetch(
                "SELECT item_key, item->>'unit_price' AS price FROM canonical_items"
            )
        }
        shadow = await _count(conn, "shadow_items")
        status = await conn.fetchval("SELECT status FROM ingestion_runs WHERE run_id = $1", run_id)
    assert decision.status == "rolled_back"
    assert all(price == "2.00" for price in prices.values())  # never touched
    assert len(prices) == 4
    assert shadow == 0
    assert status == "rolled_back"


async def test_state_machine_refuses_transitions_from_wrong_state(pool) -> None:
    run_id = await _blocked_run_with_shadow(pool)
    async with pool.acquire() as conn:
        await rollback_run(conn, run_id=run_id)
        with pytest.raises(ValueError, match="rolled_back"):
            await approve_run(conn, run_id=run_id)  # already consumed
        with pytest.raises(ValueError, match="rolled_back"):
            await rollback_run(conn, run_id=run_id)  # double rollback
