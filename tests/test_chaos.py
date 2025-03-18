"""Chaos / fault-injection: the failure modes on-call actually gets paged for.

Five scenarios, all in-process (My Planning 011): a 429 storm against the
poller, a truncated 50k partner feed hitting the blast-radius gate, an
out-of-order webhook race under concurrent delivery, an invalid-HMAC flood,
and the full DLQ -> adapter-fix -> replay recovery loop with metrics.
"""

import asyncio
import json
import time

import httpx
from httpx import ASGITransport

from catalogmesh.db.repo import start_run
from catalogmesh.dlq import replay_run
from catalogmesh.guard import finalize_run
from catalogmesh.health import merchant_health
from catalogmesh.metrics import (
    DLQ_RATE_BY_ERROR_TYPE,
    INGESTION_LAG_SECONDS,
    reset_for_tests,
)
from catalogmesh.transports import (
    CsvIngestor,
    RestPoller,
    TokenBucket,
    create_webhook_app,
    sign_body,
)
from catalogmesh.worker import run_worker
from tests.conftest import enqueue, process_one, seed_merchant, ts
from tests.test_csv_ingestor import good_row, write_csv

SECRET = b"whsec-chaos"
WRONG_SECRET = b"whsec-attacker"
MERCHANT = "m-chaos"
RESTAURANT_ITEM = {
    "item_id": "burger",
    "name": "Chaos Burger",
    "price": "9.50",
    "meal_periods": ["lunch"],
}


# ---------------------------------------------------------------------------
# 1. 429 storm: Retry-After honored, limiter penalized, nothing lost
# ---------------------------------------------------------------------------


async def test_429_storm_every_page_eventually_ingested(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    attempts: dict[str, int] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page", "1")
        attempts[page] = attempts.get(page, 0) + 1
        if attempts[page] <= 2:  # every page is throttled twice before serving
            return httpx.Response(429, headers={"Retry-After": "0"})
        number = int(page)
        if number <= 3:
            return httpx.Response(
                200,
                json=[
                    {**RESTAURANT_ITEM, "item_id": f"r{number}-a"},
                    {**RESTAURANT_ITEM, "item_id": f"r{number}-b"},
                ],
            )
        return httpx.Response(200, json=[])

    limiter = TokenBucket(capacity=10_000, rate=10_000.0)
    penalties: list[float] = []
    original_penalize = limiter.penalize

    def penalize_spy() -> None:
        penalties.append(limiter.rate)
        original_penalize()

    limiter.penalize = penalize_spy  # type: ignore[method-assign]
    sleeps: list[float] = []

    async def record(seconds: float) -> None:
        sleeps.append(seconds)

    poller = RestPoller(
        pool=pool,
        merchant_id=MERCHANT,
        base_url="https://storm.example.test/api/items",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        limiter=limiter,
        contract_version=1,
        max_attempts=5,
        sleep=record,
    )
    report = await poller.poll()

    # Every page fought through two 429s; all six items were accepted.
    assert report.accepted == 6
    assert attempts == {"1": 3, "2": 3, "3": 3, "4": 3}
    assert len(penalties) >= 4  # adaptive limiter throttled on every page
    assert len(sleeps) >= 4  # ...and slept out the Retry-After each time

    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    async with pool.acquire() as conn:
        # Poll output stages to shadow; the blast-radius gate publishes it.
        run_id = int(
            await conn.fetchval(
                "SELECT run_id FROM ingestion_runs WHERE source = 'poll' ORDER BY run_id DESC"
            )
        )
        decision = await finalize_run(conn, run_id=run_id)
        live = await conn.fetchval("SELECT count(*) FROM canonical_items")
    assert decision.status == "completed"
    assert live == 6  # storm absorbed, zero items lost


# ---------------------------------------------------------------------------
# 2. truncated 50k feed: gate blocks, live catalog untouched
# ---------------------------------------------------------------------------


async def test_truncated_50k_feed_blocked_and_live_untouched(pool, tmp_path) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="supermarket")
    # Seed a 50k-item live catalog set-based (one statement, not 50k round trips).
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO canonical_items (
                merchant_id, item_key, contract_version, item,
                source_updated_at, updated_at
            )
            SELECT $1, 'SKU-' || i, 2,
                   jsonb_build_object(
                       'sku', 'SKU-' || i,
                       'name', 'Product ' || i,
                       'unit_price', (i % 90 + 1) || '.99',
                       'stock_count', '5'
                   ),
                   now() - interval '1 day', now() - interval '1 day'
            FROM generate_series(1, 50000) AS i
            """,
            MERCHANT,
        )
        live_before = await conn.fetchval("SELECT count(*) FROM canonical_items")
    assert live_before == 50_000

    # The partner's 50k export dies mid-transfer: we only got the first 1000 rows.
    path = tmp_path / "truncated.csv"
    write_csv(path, [good_row(i) for i in range(1, 1001)])
    await CsvIngestor(pool=pool, merchant_id=MERCHANT).ingest_file(path)
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)

    async with pool.acquire() as conn:
        run_id = int(
            await conn.fetchval(
                "SELECT run_id FROM ingestion_runs WHERE source = 'csv' ORDER BY run_id DESC"
            )
        )
        decision = await finalize_run(conn, run_id=run_id)
        live_after = await conn.fetchval("SELECT count(*) FROM canonical_items")
        shadow = await conn.fetchval("SELECT count(*) FROM shadow_items WHERE run_id = $1", run_id)

    # 49000 of 50000 vanished from the partner's view -> 98% deactivation.
    assert "deactivated_pct" in decision.tripped
    assert decision.status == "blocked_pending_approval"
    assert live_after == 50_000  # the gate never touched live
    assert shadow == 1000  # staged exactly what the truncated file contained


# ---------------------------------------------------------------------------
# 3. out-of-order webhook race: newest event wins regardless of order
# ---------------------------------------------------------------------------


async def test_out_of_order_webhook_race_keeps_newest_price(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    app = create_webhook_app(pool=pool, secret=SECRET)
    now = int(time.time())
    newest = {**RESTAURANT_ITEM, "price": "111.00"}
    older = {**RESTAURANT_ITEM, "price": "99.00"}

    def post(body: dict, event_time: int) -> tuple[bytes, dict[str, str]]:
        raw = json.dumps(body).encode()
        return raw, {
            "X-Signature": sign_body(raw, secret=SECRET),
            "X-Timestamp": str(event_time),
            "X-Contract-Version": "1",
        }

    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://wh.test") as client:
        new_body, new_headers = post(newest, now)  # the fresher event...
        old_body, old_headers = post(older, now - 10)  # ...arrives with the stale one
        # Concurrent delivery: enqueue order between the two is nondeterministic.
        responses = await asyncio.gather(
            client.post(f"/webhooks/{MERCHANT}", content=new_body, headers=new_headers),
            client.post(f"/webhooks/{MERCHANT}", content=old_body, headers=old_headers),
        )
    assert [r.status_code for r in responses] == [202, 202]

    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT item->>'price' AS price FROM canonical_items "
            "WHERE merchant_id = $1 AND item_key = 'burger'",
            MERCHANT,
        )
        stale = await conn.fetchval(
            "SELECT count(*) FROM dlq_records WHERE error_type = 'STALE_EVENT'"
        )
        failed = await conn.fetchval("SELECT count(*) FROM ingestion_jobs WHERE status = 'failed'")

    # Whatever order the two jobs claimed in, the newest event must hold.
    assert row is not None and row["price"] == "111.00"
    assert failed == 0
    assert stale <= 1  # at most the older event was dropped as stale


# ---------------------------------------------------------------------------
# 4. invalid-HMAC flood: nothing persisted, valid traffic still flows
# ---------------------------------------------------------------------------


async def test_invalid_hmac_flood_rejected_then_valid_accepted(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="restaurant")
    app = create_webhook_app(pool=pool, secret=SECRET)
    body = json.dumps(RESTAURANT_ITEM).encode()

    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://wh.test") as client:
        for _ in range(5):
            response = await client.post(
                f"/webhooks/{MERCHANT}",
                content=body,
                headers={
                    "X-Signature": sign_body(body, secret=WRONG_SECRET),
                    "X-Timestamp": str(int(time.time())),
                },
            )
            assert response.status_code == 401

        async with pool.acquire() as conn:
            assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0
            assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 0

        # The flood never poisons the channel: honest traffic still lands.
        good = await client.post(
            f"/webhooks/{MERCHANT}",
            content=body,
            headers={
                "X-Signature": sign_body(body, secret=SECRET),
                "X-Timestamp": str(int(time.time())),
            },
        )
    assert good.status_code == 202
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 1
        assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 1


# ---------------------------------------------------------------------------
# 5. end-to-end DLQ recovery: ingest -> typed DLQ -> fix -> replay -> fresh
# ---------------------------------------------------------------------------


async def test_end_to_end_dlq_replay_recovery(pool, monkeypatch) -> None:
    reset_for_tests()
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    async with pool.acquire() as conn:
        run_id = await start_run(conn, merchant_id=MERCHANT, source="webhook")
    bad = {
        "product_code": "NDC-CHAOS",
        "name": "Chaos Pill",
        "rx_required": False,
        "active_ingredient": "chaos",
        "dosage": "5 tablets",  # adapter bug: unit outside mg|mcg|g|ml|iu
        "price": "2.22",
    }
    await enqueue(
        pool,
        bad,
        idempotency_key="chaos-bad",
        source_updated_at=ts(1),
        merchant_id=MERCHANT,
        run_id=run_id,
    )
    assert await process_one(pool) == "dlq"
    assert DLQ_RATE_BY_ERROR_TYPE.value("SCHEMA_MISMATCH") == 1.0
    assert INGESTION_LAG_SECONDS.count >= 1

    # The deploy lands: the adapter now maps tablets onto a contract unit.
    monkeypatch.setattr(
        "catalogmesh.contracts.pharmacy.v1.normalize_dosage",
        lambda value: value.strip().lower().replace(" tablets", "mg"),
    )
    async with pool.acquire() as conn:
        report = await replay_run(conn, run_id=run_id)
        health = await merchant_health(conn, max_age_seconds=3600.0)

    assert report.counts["replayed"] == 1
    assert report.counts["still_invalid"] == 0
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT d.replayed_at, c.item_key FROM dlq_records d "
            "JOIN raw_payloads p ON p.payload_id = d.payload_id "
            "LEFT JOIN canonical_items c ON c.merchant_id = d.merchant_id "
            " AND c.item_key = 'NDC-CHAOS' "
            "WHERE p.idempotency_key = 'chaos-bad'"
        )
        jobs = await conn.fetchval("SELECT count(*) FROM ingestion_jobs")
    assert row["replayed_at"] is not None
    assert row["item_key"] == "NDC-CHAOS"  # recovered straight into live
    assert jobs == 1  # no re-enqueue — replay never touches the queue

    entry = next(m for m in health if m.merchant_id == MERCHANT)
    assert entry.fresh is True
    assert entry.dlq_records == 1  # audited forever, just no longer open
