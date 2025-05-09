"""Observability: the hand-rolled Prometheus registry, the operational
endpoints (/metrics, /health/merchants), and the metric hooks wired into
the DLQ writer, the blast-radius gate, and the worker loop."""

import re

import httpx
from httpx import ASGITransport

from catalogmesh.contracts import LATEST_VERSION
from catalogmesh.db.repo import start_run, upsert_canonical, upsert_shadow
from catalogmesh.guard import finalize_run
from catalogmesh.metrics import (
    CIRCUIT_BREAKER_TRIPS_TOTAL,
    DLQ_RATE_BY_ERROR_TYPE,
    INGESTION_LAG_SECONDS,
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    reset_for_tests,
)
from catalogmesh.observability import create_app
from tests.conftest import enqueue, process_one, seed_merchant, ts

SECRET = b"whsec-obs"
MERCHANT = "m-obs"


# ---------------------------------------------------------------------------
# registry unit tests (no database)
# ---------------------------------------------------------------------------


def test_counter_renders_labels_and_totals() -> None:
    counter = Counter("demo_total", 'demo "help"', label_names=("kind",))
    counter.inc("a")
    counter.inc("b", amount=2.5)
    lines = counter.render()
    assert lines[0] == '# HELP demo_total demo \\"help\\"'
    assert lines[1] == "# TYPE demo_total counter"
    assert 'demo_total{kind="a"} 1.0' in lines
    assert 'demo_total{kind="b"} 2.5' in lines
    assert counter.value("b") == 2.5
    assert counter.total() == 3.5


def test_counter_rejects_wrong_label_arity() -> None:
    counter = Counter("arity_total", "h", label_names=("kind",))
    try:
        counter.inc()  # missing the required label
    except ValueError as exc:
        assert "expects labels" in str(exc)
    else:  # pragma: no cover - the raise is the contract
        raise AssertionError("missing label must raise")


def test_histogram_buckets_are_cumulative_with_inf() -> None:
    hist = Histogram("demo_seconds", "latency", buckets=(1.0, 10.0))
    for value in (0.5, 0.7, 5.0, 50.0):
        hist.observe(value)
    lines = hist.render()
    assert 'demo_seconds_bucket{le="1.0"} 2' in lines
    assert 'demo_seconds_bucket{le="10.0"} 3' in lines
    assert 'demo_seconds_bucket{le="+Inf"} 4' in lines
    assert "demo_seconds_sum 56.2" in lines
    assert "demo_seconds_count 4" in lines
    assert hist.count == 4


def test_gauge_renders_only_once_set() -> None:
    gauge = Gauge("demo_gauge", "g")
    assert gauge.render()[-1] == "# TYPE demo_gauge gauge"
    gauge.set(3.5)
    assert gauge.render()[-1] == "demo_gauge 3.5"


def test_registry_exposes_the_four_platform_metrics() -> None:
    body = REGISTRY.render()
    for name in (
        "ingestion_lag_seconds",
        "dlq_rate_by_error_type",
        "circuit_breaker_trips_total",
        "catalog_freshness_p95_seconds",
    ):
        assert f"# TYPE {name} " in body, f"{name} missing from exposition"


# ---------------------------------------------------------------------------
# endpoint tests
# ---------------------------------------------------------------------------


async def test_metrics_endpoint_serves_prometheus_text(pool) -> None:
    reset_for_tests()
    INGESTION_LAG_SECONDS.observe(0.25)
    DLQ_RATE_BY_ERROR_TYPE.inc("schema_mismatch")
    app = await create_app(pool, SECRET)
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://obs.test") as client:
        response = await client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    body = response.text
    assert "ingestion_lag_seconds_bucket" in body
    assert 'dlq_rate_by_error_type{error_type="schema_mismatch"} 1.0' in body
    match = re.search(r"^catalog_freshness_p95_seconds ([0-9.eE+-]+)$", body, re.M)
    assert match is not None  # the endpoint always sets the gauge
    assert float(match.group(1)) >= 0.0


async def test_health_endpoint_reports_freshness_and_queues(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    async with pool.acquire() as conn:
        await upsert_canonical(
            conn,
            merchant_id=MERCHANT,
            item_key="RX-1",
            contract_version=LATEST_VERSION,
            item={"product_code": "RX-1", "name": "Aspirin", "price": "1.00"},
            source_updated_at=ts(1),
        )
    app = await create_app(pool, SECRET)
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://obs.test") as client:
        response = await client.get("/health/merchants")
    assert response.status_code == 200
    payload = response.json()
    assert payload["max_age_seconds"] == 3600.0
    assert payload["all_fresh"] is True
    entry = next(m for m in payload["merchants"] if m["merchant_id"] == MERCHANT)
    assert entry["catalog_age_seconds"] is not None
    assert entry["catalog_age_seconds"] >= 0.0
    assert entry["pending_jobs"] == 0
    assert entry["dlq_records"] == 0
    assert entry["fresh"] is True


async def test_health_endpoint_flags_stale_catalog(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    async with pool.acquire() as conn:
        await upsert_canonical(
            conn,
            merchant_id=MERCHANT,
            item_key="RX-1",
            contract_version=LATEST_VERSION,
            item={"product_code": "RX-1", "name": "Aspirin", "price": "1.00"},
            source_updated_at=ts(1),
        )
        # Age the catalog past the budget.
        await conn.execute("UPDATE canonical_items SET updated_at = now() - interval '2 hours'")
    app = await create_app(pool, SECRET, max_age_seconds=60.0)
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://obs.test") as client:
        response = await client.get("/health/merchants")
    payload = response.json()
    assert payload["all_fresh"] is False
    entry = next(m for m in payload["merchants"] if m["merchant_id"] == MERCHANT)
    assert entry["fresh"] is False
    assert entry["catalog_age_seconds"] > 60.0


async def test_health_endpoint_reports_actionable_counts(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    enqueued = await enqueue(
        pool,
        {"product_code": "RX-AGED"},
        idempotency_key="aged-job",
        source_updated_at=ts(1),
        merchant_id=MERCHANT,
    )
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO dlq_records (payload_id, merchant_id, error_type, error_detail) "
            "VALUES ($1, $2, 'SCHEMA_MISMATCH', 'open')",
            enqueued.payload_id,
            MERCHANT,
        )
        await conn.execute(
            "INSERT INTO dlq_records "
            "(payload_id, merchant_id, error_type, error_detail, replayed_at) "
            "VALUES ($1, $2, 'INVALID_PRICE', 'resolved', now())",
            enqueued.payload_id,
            MERCHANT,
        )
        run_id = await start_run(conn, merchant_id=MERCHANT, source="csv")
        await conn.execute(
            "UPDATE ingestion_runs SET status = 'blocked_pending_approval' WHERE run_id = $1",
            run_id,
        )
        await conn.execute(
            "UPDATE ingestion_jobs SET created_at = now() - interval '90 minutes' "
            "WHERE payload_id = $1",
            enqueued.payload_id,
        )
    app = await create_app(pool, SECRET)
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://obs.test") as client:
        response = await client.get("/health/merchants")
    assert response.status_code == 200
    payload = response.json()
    entry = next(m for m in payload["merchants"] if m["merchant_id"] == MERCHANT)
    assert entry["pending_jobs"] == 1
    assert entry["open_dlq_records"] == 1
    assert entry["replayed_dlq_records"] == 1
    assert entry["dlq_records"] == 2
    assert entry["blocked_runs"] == 1
    assert entry["oldest_pending_job_age_seconds"] is not None
    assert entry["oldest_pending_job_age_seconds"] >= 5400.0
    assert payload["open_dlq_records"] == 1
    assert payload["replayed_dlq_records"] == 1
    assert payload["blocked_runs"] == 1
    assert payload["oldest_pending_job_age_seconds"] == entry["oldest_pending_job_age_seconds"]


# ---------------------------------------------------------------------------
# hook tests (the instruments fire from real platform paths)
# ---------------------------------------------------------------------------


async def test_dlq_writer_increments_error_type_counter(pool) -> None:
    reset_for_tests()
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    bad = {
        "product_code": "NDC-1",
        "name": "Ibuprofen",
        "rx_required": False,
        "active_ingredient": "ibuprofen",
        "dosage": "5 tablets",  # unit not in mg|mcg|g|ml|iu
        "price": "8.99",
    }
    await enqueue(
        pool,
        bad,
        idempotency_key="bad-dosage",
        source_updated_at=ts(1),
        merchant_id=MERCHANT,
    )
    assert await process_one(pool) == "dlq"
    assert DLQ_RATE_BY_ERROR_TYPE.total() == 1.0
    assert DLQ_RATE_BY_ERROR_TYPE.value("SCHEMA_MISMATCH") == 1.0


async def test_worker_records_ingestion_lag(pool) -> None:
    reset_for_tests()
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    good = {
        "product_code": "NDC-2",
        "name": "Aspirin",
        "rx_required": False,
        "active_ingredient": "aspirin",
        "dosage": "100mg",
        "price": "4.20",
    }
    await enqueue(
        pool,
        good,
        idempotency_key="lag-payload",
        source_updated_at=ts(1),
        merchant_id=MERCHANT,
    )
    assert await process_one(pool) == "applied"
    assert INGESTION_LAG_SECONDS.count >= 1
    body = "\n".join(INGESTION_LAG_SECONDS.render())
    match = re.search(r"ingestion_lag_seconds_count (\d+)", body)
    assert match is not None and int(match.group(1)) >= 1


async def test_blast_radius_trip_increments_counter(pool) -> None:
    reset_for_tests()
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id=MERCHANT, source="csv")
        # Live: four items. Shadow: only one of them survives the sync —
        # 75% deactivation is far beyond the 25% default budget.
        for index in range(4):
            await upsert_canonical(
                conn,
                merchant_id=MERCHANT,
                item_key=f"k{index}",
                contract_version=LATEST_VERSION,
                item={
                    "sku": f"k{index}",
                    "name": f"Item {index}",
                    "unit_price": "2.00",
                    "stock_count": "5",
                },
                source_updated_at=ts(index),
            )
        await upsert_shadow(
            conn,
            run_id=run_id,
            merchant_id=MERCHANT,
            item_key="k0",
            contract_version=LATEST_VERSION,
            item={"sku": "k0", "name": "Item 0", "unit_price": "2.00", "stock_count": "9"},
            source_updated_at=ts(5),
        )
        decision = await finalize_run(conn, run_id=run_id)
    assert decision.status == "blocked_pending_approval"
    assert "deactivated_pct" in decision.tripped
    assert CIRCUIT_BREAKER_TRIPS_TOTAL.value() == 1.0
