"""CSV ingestor: chunked streaming, exact inline DLQ isolation, worker
interop, and the 50k-row bounded-memory benchmark."""

import csv
import tracemalloc
from collections import Counter
from pathlib import Path

from catalogmesh.contracts.base import gtin_check_digit
from catalogmesh.guard import finalize_run
from catalogmesh.transports import CsvIngestor
from catalogmesh.worker import run_worker
from tests.conftest import seed_merchant

MERCHANT = "m-super"
FIELDNAMES = ["sku", "name", "gtin", "unit_price", "stock_count"]


def make_gtin(index: int) -> str:
    """A structurally valid 13-digit GTIN derived from the row index."""
    data = f"590{index:09d}"  # 12 data digits
    return data + gtin_check_digit(data)


def good_row(index: int) -> dict[str, str]:
    return {
        "sku": f"SKU-{index}",
        "name": f"Product {index}",
        "gtin": make_gtin(index),
        "unit_price": f"{index % 90 + 1}.99",
        "stock_count": str(index % 500),
    }


def write_csv(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)


def _ingestor(pool, **overrides) -> CsvIngestor:
    return CsvIngestor(pool=pool, merchant_id=MERCHANT, **overrides)


async def test_valid_file_enqueues_all_rows_with_run(pool, tmp_path) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    path = tmp_path / "valid.csv"
    write_csv(path, [good_row(i) for i in range(5)])

    report = await _ingestor(pool).ingest_file(path)

    assert (report.accepted, report.duplicates, report.dlq) == (5, 0, 0)
    async with pool.acquire() as conn:
        payloads = await conn.fetchval("SELECT count(*) FROM raw_payloads")
        jobs = await conn.fetchval("SELECT count(*) FROM ingestion_jobs WHERE status = 'pending'")
        version = await conn.fetchval("SELECT contract_version FROM raw_payloads LIMIT 1")
        run = await conn.fetchrow("SELECT source FROM ingestion_runs")
    assert payloads == 5
    assert jobs == 5
    assert version == 2  # default: current contract
    assert run["source"] == "csv"


async def test_malformed_rows_isolated_with_exact_dlq_counts(pool, tmp_path) -> None:
    """Injected bad rows land in dlq_records with exact types; the batch of
    valid rows around them ingests normally — one bad row never fails a file."""
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    rows = [good_row(i) for i in range(6)]
    rows += [
        {**good_row(100), "sku": ""},  # missing required identifier
        {**good_row(101), "unit_price": "-1.00"},  # negative price
        {**good_row(102), "gtin": "4006381333932"},  # wrong check digit
        {**good_row(103), "unit_price": "not-a-price"},  # unparseable price
        {**good_row(104), "stock_count": "lots"},  # unparseable stock
    ]
    path = tmp_path / "mixed.csv"
    write_csv(path, rows)

    report = await _ingestor(pool).ingest_file(path)

    assert report.accepted == 11  # every row enqueued — raw log accepts anything
    assert report.dlq == 5  # exactly the injected bad rows
    async with pool.acquire() as conn:
        by_type = {
            row["error_type"]: row["n"]
            for row in await conn.fetch(
                "SELECT error_type, count(*) AS n FROM dlq_records GROUP BY error_type"
            )
        }
        jobs = await conn.fetchval("SELECT count(*) FROM ingestion_jobs")
        payloads = await conn.fetchval("SELECT count(*) FROM raw_payloads")
    assert by_type == {
        "SCHEMA_MISMATCH": 2,  # empty sku, bad stock_count
        "INVALID_PRICE": 2,  # negative, unparseable
        "MISSING_GTIN": 1,  # checksum
    }
    assert jobs == payloads == 11  # batch never failed


async def test_reingesting_same_file_is_noop(pool, tmp_path) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    rows = [good_row(i) for i in range(4)] + [{**good_row(50), "unit_price": "-2.00"}]
    path = tmp_path / "twice.csv"
    write_csv(path, rows)
    ingestor = _ingestor(pool)

    first = await ingestor.ingest_file(path)
    second = await ingestor.ingest_file(path)

    assert (first.accepted, first.dlq) == (5, 1)
    assert (second.accepted, second.duplicates, second.dlq) == (0, 5, 0)
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 5
        assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 5
        assert await conn.fetchval("SELECT count(*) FROM dlq_records") == 1


async def test_worker_completes_ingested_batch_end_to_end(pool, tmp_path) -> None:
    """Ingest then run the worker: good rows apply, bad rows reach terminal
    dlq state, and the inline DLQ records stay exactly as written (idempotent)."""
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    rows = [good_row(i) for i in range(20)]
    rows += [
        {**good_row(900), "unit_price": "-5.00"},
        {**good_row(901), "gtin": "4006381333932"},
        {**good_row(902), "sku": ""},
        {**good_row(903), "unit_price": "abc"},
    ]
    path = tmp_path / "e2e.csv"
    write_csv(path, rows)
    report = await _ingestor(pool).ingest_file(path)
    assert (report.accepted, report.dlq) == (24, 4)

    stats = await run_worker(pool, stop_when_idle=True, poll_interval=0.01)

    assert (stats.applied, stats.dlq, stats.failed) == (20, 4, 0)
    async with pool.acquire() as conn:
        terminal = await conn.fetchval(
            "SELECT count(*) FROM ingestion_jobs WHERE status IN ('done', 'dlq') AND attempts = 1"
        )
        shadow = await conn.fetchval("SELECT count(*) FROM shadow_items")
        canonical = await conn.fetchval("SELECT count(*) FROM canonical_items")
        dlq_total = await conn.fetchval("SELECT count(*) FROM dlq_records")
        stale = await conn.fetchval(
            "SELECT count(*) FROM dlq_records WHERE error_type = 'STALE_EVENT'"
        )
        run_id = await conn.fetchval("SELECT run_id FROM ingestion_runs WHERE source = 'csv'")
        decision = await finalize_run(conn, run_id=run_id)
        canonical_after = await conn.fetchval("SELECT count(*) FROM canonical_items")
        shadow_after = await conn.fetchval("SELECT count(*) FROM shadow_items")
        run_status = await conn.fetchval(
            "SELECT status FROM ingestion_runs WHERE run_id = $1", run_id
        )
    assert terminal == 24  # every job finished exactly once
    assert shadow == 20  # staged first — live untouched until the guard publishes
    assert canonical == 0
    assert decision.status == "completed"
    assert decision.tripped == ()
    assert canonical_after == 20  # only valid rows reached the live catalog
    assert shadow_after == 0  # published shadow is consumed
    assert run_status == "completed"
    assert dlq_total == 4  # worker re-validation did not duplicate inline rows
    assert stale == 0


async def test_benchmark_50k_rows_bounded_memory_exact_dlq(pool, tmp_path) -> None:
    """50,000-row supermarket export: constant-memory streaming (peak traced
    allocation stays chunk-sized) and exact DLQ counts for injected bad rows."""
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    path = tmp_path / "big.csv"
    total = 50_000
    bad_stride = 1_250  # 40 bad rows total, cycling through three types
    expected_dlq: Counter[str] = Counter()

    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
        writer.writeheader()
        for index in range(total):
            row = good_row(index)
            bad_at = index % bad_stride == 0
            if bad_at:
                kind = (index // bad_stride) % 3
                if kind == 0:
                    row["sku"] = ""
                    expected_dlq["SCHEMA_MISMATCH"] += 1
                elif kind == 1:
                    row["unit_price"] = "-1.00"
                    expected_dlq["INVALID_PRICE"] += 1
                else:
                    row["gtin"] = "4006381333932"
                    expected_dlq["MISSING_GTIN"] += 1
            writer.writerow(row)
    assert sum(expected_dlq.values()) == 40

    ingestor = _ingestor(pool, chunk_size=500)
    tracemalloc.start()
    try:
        report = await ingestor.ingest_file(path)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    # Streaming proof: peak stays chunk-sized. Holding all 50k rows (or their
    # pydantic models) in memory would blow far past this bound.
    assert peak < 8 * 1024 * 1024, f"peak {peak} bytes — not constant-memory"

    assert report.accepted == total
    assert report.dlq == 40
    assert report.duplicates == 0

    async with pool.acquire() as conn:
        payloads = await conn.fetchval("SELECT count(*) FROM raw_payloads")
        jobs = await conn.fetchval("SELECT count(*) FROM ingestion_jobs")
        by_type = {
            row["error_type"]: row["n"]
            for row in await conn.fetch(
                "SELECT error_type, count(*) AS n FROM dlq_records GROUP BY error_type"
            )
        }
    assert payloads == total
    assert jobs == total
    assert by_type == dict(expected_dlq)  # exact DLQ counts per injected type
