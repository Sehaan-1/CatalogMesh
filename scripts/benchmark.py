"""CatalogMesh benchmark: worker throughput, webhook latency, CSV scale,
metrics scrape, 50k live seed.

Run from the repository root:

    PYTHONPATH=src .venv/bin/python scripts/benchmark.py

Boots a throwaway Postgres 16 (pgserver), so it never touches your data.
The README quotes numbers produced by this script."""

import asyncio
import csv
import json
import statistics
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import httpx
from httpx import ASGITransport

from catalogmesh.contracts.base import gtin_check_digit
from catalogmesh.db import create_pool
from catalogmesh.db.migrate import apply_pending_migrations
from catalogmesh.db.repo import enqueue_payload, ensure_merchant, start_run
from catalogmesh.guard import finalize_run
from catalogmesh.observability import create_app
from catalogmesh.transports import CsvIngestor, sign_body
from catalogmesh.worker import run_worker

SECRET = b"bench"
ITEM = {"item_id": "b1", "name": "Bench", "price": "5.00", "meal_periods": ["lunch"]}


def gtin(i):
    d = f"590{i:09d}"
    return d + gtin_check_digit(d)


async def main():
    import pgserver

    datadir = tempfile.mkdtemp(prefix="bench-pg-")
    server = pgserver.get_server(datadir)
    dsn = server.get_uri()
    conn = await asyncpg.connect(dsn)
    await apply_pending_migrations(conn)
    await conn.close()

    pool = await create_pool(dsn)
    async with pool.acquire() as c:
        await ensure_merchant(c, merchant_id="b-rest", vertical="restaurant", name="Bench")
        await ensure_merchant(c, merchant_id="b-super", vertical="supermarket", name="Bench")
        await ensure_merchant(c, merchant_id="b-pharm", vertical="pharmacy", name="Bench")

    # 1. worker throughput: 500 payloads -> applied
    async with pool.acquire() as c:
        run_id = await start_run(c, merchant_id="b-rest", source="webhook")
    t0 = time.perf_counter()
    async with pool.acquire() as c:
        for i in range(500):
            await enqueue_payload(
                c,
                merchant_id="b-rest",
                payload={**ITEM, "item_id": f"w{i}", "name": f"W{i}"},
                idempotency_key=f"bench-{i}",
                source_updated_at=datetime(2026, 3, 1, 1, i % 60, tzinfo=UTC),
                run_id=run_id,
            )
    enqueue_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    worker_s = time.perf_counter() - t0
    print(
        f"worker: 500 payloads in {worker_s:.2f}s -> {500 / worker_s:.0f} payloads/s "
        f"(enqueue {enqueue_s:.2f}s)"
    )

    # 2. webhook latency via ASGI (50 posts)
    app = await create_app(pool, SECRET)
    transport = ASGITransport(app=app)
    lat = []
    async with httpx.AsyncClient(transport=transport, base_url="http://bench") as client:
        for i in range(50):
            body = json.dumps({**ITEM, "item_id": f"h{i}"}).encode()
            hdr = {
                "X-Signature": sign_body(body, secret=SECRET),
                "X-Timestamp": str(int(time.time())),
                "X-Contract-Version": "1",
            }
            t0 = time.perf_counter()
            r = await client.post("/webhooks/b-rest", content=body, headers=hdr)
            lat.append((time.perf_counter() - t0) * 1000)
            assert r.status_code == 202, r.status_code
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    lat.sort()
    print(
        f"webhook ASGI: n=50 p50={statistics.median(lat):.1f}ms "
        f"p95={lat[47]:.1f}ms max={lat[-1]:.1f}ms"
    )

    # 3. CSV 5000 rows: ingest + worker + finalize
    path = Path(tempfile.mkdtemp()) / "bench.csv"
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["sku", "name", "gtin", "unit_price", "stock_count"])
        w.writeheader()
        for i in range(1, 5001):
            w.writerow(
                {
                    "sku": f"S{i}",
                    "name": f"P{i}",
                    "gtin": gtin(i),
                    "unit_price": f"{i % 90 + 1}.99",
                    "stock_count": str(i % 500),
                }
            )
    t0 = time.perf_counter()
    await CsvIngestor(pool=pool, merchant_id="b-super").ingest_file(path)
    ingest_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
    csv_worker_s = time.perf_counter() - t0
    async with pool.acquire() as c:
        rid = await c.fetchval(
            "SELECT run_id FROM ingestion_runs WHERE source = 'csv' ORDER BY run_id DESC"
        )
        t0 = time.perf_counter()
        d = await finalize_run(c, run_id=int(rid))
        fin_s = time.perf_counter() - t0
    total = ingest_s + csv_worker_s + fin_s
    print(
        f"csv 5000 rows: ingest {ingest_s:.2f}s + worker {csv_worker_s:.2f}s + "
        f"finalize {fin_s:.2f}s = {total:.2f}s -> {5000 / total:.0f} rows/s "
        f"(status {d.status})"
    )

    # 4. metrics scrape
    ml = []
    async with httpx.AsyncClient(transport=transport, base_url="http://bench") as client:
        for _ in range(50):
            t0 = time.perf_counter()
            r = await client.get("/metrics")
            ml.append((time.perf_counter() - t0) * 1000)
            assert r.status_code == 200
    ml.sort()
    print(f"/metrics scrape: n=50 p50={statistics.median(ml):.1f}ms p95={ml[47]:.1f}ms")

    # 5. 50k set-based live seed
    async with pool.acquire() as c:
        t0 = time.perf_counter()
        await c.execute("""
            INSERT INTO canonical_items (merchant_id, item_key, contract_version, item,
                source_updated_at, updated_at)
            SELECT 'b-super', 'L' || i, 2,
                jsonb_build_object('sku','L'||i,'name','P'||i,'unit_price',(i%90+1)||'.99','stock_count','5'),
                now() - interval '1 day', now() - interval '1 day'
            FROM generate_series(1, 50000) AS i
            ON CONFLICT DO NOTHING
        """)
        seed_s = time.perf_counter() - t0
    print(f"50k live seed (set-based SQL): {seed_s:.2f}s")

    await pool.close()
    server.cleanup()


asyncio.run(main())
