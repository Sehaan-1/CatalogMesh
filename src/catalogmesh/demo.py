"""End-to-end three-vertical demo: ``python -m catalogmesh.demo``.

One command brings up the whole platform against a single Postgres:

1. waits for the database and applies migrations (the schema is RESET on
   start by default — pass ``--keep-data`` to preserve it),
2. registers one merchant per vertical (restaurant, supermarket, pharmacy),
3. runs three REAL ingestion flows through real transports: pharmacy via a
   signed webhook POST, restaurant via REST polling, supermarket via CSV,
4. drains the worker and publishes every run through the blast-radius gate,
5. prints a report and keeps serving the operational endpoints
   (``/``, ``/metrics``, ``/health/merchants``, ``/webhooks/{merchant}``).

``--once`` prints the report and exits — that is what the test suite and CI
use; without it the process stays up as the demo server (port 8000).
"""

import argparse
import asyncio
import csv
import json
import os
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import uvicorn
from fastapi import FastAPI
from httpx import ASGITransport

from catalogmesh.contracts.base import gtin_check_digit
from catalogmesh.db import create_pool
from catalogmesh.db.migrate import apply_pending_migrations
from catalogmesh.db.repo import ensure_merchant
from catalogmesh.guard import finalize_run
from catalogmesh.health import merchant_health
from catalogmesh.metrics import INGESTION_LAG_SECONDS
from catalogmesh.observability import create_app
from catalogmesh.transports import CsvIngestor, RestPoller, TokenBucket, sign_body
from catalogmesh.worker import run_worker

DSN_ENV = "CATALOGMESH_DATABASE_URL"
SECRET_ENV = "CATALOGMESH_WEBHOOK_SECRET"
DEFAULT_DSN = "postgresql://catalogmesh:catalogmesh@localhost:5432/catalogmesh"
DEFAULT_SECRET = b"demo-secret"

MERCHANTS = (
    ("demo-restaurant", "restaurant", "Demo Bistro"),
    ("demo-supermarket", "supermarket", "Demo Market"),
    ("demo-pharmacy", "pharmacy", "Demo Apothecary"),
)

CSV_FIELDNAMES = ("sku", "name", "gtin", "unit_price", "stock_count")


def _gtin(index: int) -> str:
    data = f"590{index:09d}"
    return data + gtin_check_digit(data)


def _pharmacy_payload(index: int) -> dict[str, Any]:
    return {
        "product_code": f"RX-DEMO-{index:03d}",
        "name": f"Demo Vitamin {index}",
        "rx_required": False,
        "active_ingredient": "vitamin",
        "dosage": "100mg",
        "price": f"{4 + index}.99",
    }


def _restaurant_items() -> list[dict[str, Any]]:
    # Price nudges every run so a restarted demo re-stages instead of
    # hitting content-hash idempotency (which would stage nothing and trip
    # the deactivation gate against the previous run's live rows).
    drift = (int(time.time()) % 60) / 100
    return [
        {
            "item_id": f"demo-dish-{i}",
            "name": f"Demo Dish {i}",
            "price": f"{9.5 + drift + i:.2f}",
            "meal_periods": ["lunch", "dinner"],
        }
        for i in range(1, 7)
    ]


def _write_demo_csv(path: Path) -> None:
    drift = int(time.time()) % 1000
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDNAMES)
        writer.writeheader()
        for index in range(1, 41):
            writer.writerow(
                {
                    "sku": f"SKU-DEMO-{index:03d}",
                    "name": f"Demo Product {index}",
                    "gtin": _gtin(index),
                    "unit_price": f"{index % 90 + 1}.99",
                    "stock_count": str((index + drift) % 500),
                }
            )


async def _wait_for_db(dsn: str, *, attempts: int = 60) -> None:
    for attempt in range(attempts):
        try:
            conn = await asyncpg.connect(dsn)
        except OSError:
            if attempt == attempts - 1:
                raise
            await asyncio.sleep(1)
        else:
            await conn.close()
            return


async def _reset_schema(dsn: str) -> None:
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("DROP SCHEMA IF EXISTS public CASCADE")
        await conn.execute("CREATE SCHEMA public")
    finally:
        await conn.close()


def _add_demo_routes(app: FastAPI) -> None:
    @app.get("/")
    async def root() -> dict[str, Any]:
        return {
            "service": "catalogmesh-demo",
            "verticals": [vertical for _, vertical, _ in MERCHANTS],
            "endpoints": ["/", "/metrics", "/health/merchants", "/webhooks/{merchant}"],
        }

    @app.get("/demo/pos/items")
    async def mock_pos(page: int = 1) -> list[dict[str, Any]]:
        """The fake partner POS the demo poller reads (page 1, then empty)."""
        return _restaurant_items() if page == 1 else []


async def _run_flows(pool: asyncpg.Pool, app: FastAPI, secret: bytes) -> None:
    """Drive all three verticals through real transports, then publish."""
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://demo.local") as client:
        # 1. pharmacy: signed webhook POSTs straight into the receiver
        for index in range(1, 4):
            body = json.dumps(_pharmacy_payload(index)).encode()
            response = await client.post(
                "/webhooks/demo-pharmacy",
                content=body,
                headers={
                    "X-Signature": sign_body(body, secret=secret),
                    "X-Timestamp": str(int(time.time())),
                    "X-Contract-Version": "1",
                },
            )
            if response.status_code != 202:
                raise RuntimeError(f"webhook rejected: {response.status_code} {response.text}")
        # Webhook items are watermark-guarded at apply time — no gate needed.
        await run_worker(pool, stop_when_idle=True, poll_interval=0.01)

        # 2. restaurant: REST poll of the in-process mock POS
        poller = RestPoller(
            pool=pool,
            merchant_id="demo-restaurant",
            base_url="http://demo.local/demo/pos/items",
            client=client,
            limiter=TokenBucket(capacity=10_000, rate=10_000.0),
            contract_version=1,
        )
        await poller.poll()
        await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
        await _finalize_latest(pool, source="poll")

        # 3. supermarket: CSV file ingest
        csv_path = Path(os.environ.get("TMPDIR", "/tmp")) / "catalogmesh-demo.csv"
        _write_demo_csv(csv_path)
        await CsvIngestor(pool=pool, merchant_id="demo-supermarket").ingest_file(csv_path)
        await run_worker(pool, stop_when_idle=True, poll_interval=0.01)
        await _finalize_latest(pool, source="csv")


async def _finalize_latest(pool: asyncpg.Pool, *, source: str) -> None:
    async with pool.acquire() as conn:
        run_id = await conn.fetchval(
            "SELECT run_id FROM ingestion_runs WHERE source = $1 ORDER BY run_id DESC",
            source,
        )
        if run_id is None:
            raise RuntimeError(f"no {source!r} run was created")
        decision = await finalize_run(conn, run_id=int(run_id))
        if decision.status != "completed":
            raise RuntimeError(
                f"{source} run {run_id} did not publish: "
                f"{decision.status} (tripped: {decision.tripped})"
            )


async def _report(pool: asyncpg.Pool) -> str:
    async with pool.acquire() as conn:
        health = await merchant_health(conn, max_age_seconds=3600.0)
        dlq_total = await conn.fetchval("SELECT count(*) FROM dlq_records")
    lines = [
        "",
        "=" * 72,
        " CatalogMesh demo — end-to-end report",
        "=" * 72,
        f"{'merchant':<18}{'vertical':<14}{'age_s':>10}{'pending':>9}{'dlq':>6}  fresh",
    ]
    for entry in health:
        age = f"{entry.catalog_age_seconds:.1f}" if entry.catalog_age_seconds is not None else "-"
        lines.append(
            f"{entry.merchant_id:<18}{_vertical_of(entry.merchant_id):<14}"
            f"{age:>10}{entry.pending_jobs:>9}{entry.dlq_records:>6}  "
            f"{'yes' if entry.fresh else 'NO'}"
        )
    lines += [
        "-" * 72,
        f"dlq records total: {dlq_total}",
        f"ingestion lag observations: {INGESTION_LAG_SECONDS.count}",
        "metrics: /metrics  |  per-merchant health: /health/merchants",
        "=" * 72,
        "",
    ]
    return "\n".join(lines)


def _vertical_of(merchant_id: str) -> str:
    return next(vertical for mid, vertical, _ in MERCHANTS if mid == merchant_id)


async def _demo(args: argparse.Namespace) -> int:
    await _wait_for_db(args.dsn)
    if not args.keep_data:
        await _reset_schema(args.dsn)
    pool = await create_pool(args.dsn)
    try:
        async with pool.acquire() as conn:
            applied = await apply_pending_migrations(conn)
            for merchant_id, vertical, name in MERCHANTS:
                await ensure_merchant(conn, merchant_id=merchant_id, vertical=vertical, name=name)
        if applied:
            print(f"applied migrations: {', '.join(applied)}")

        secret = os.environ.get(SECRET_ENV, "").encode() or DEFAULT_SECRET
        app = await create_app(pool, secret)
        _add_demo_routes(app)

        await _run_flows(pool, app, secret)
        report = await _report(pool)
        print(report)

        if args.once:
            return 0

        config = uvicorn.Config(app, host=args.host, port=args.port, log_level="warning")
        server = uvicorn.Server(config)
        print(
            f"demo server listening on http://{args.host}:{args.port}/ "
            f"(endpoints: /metrics, /health/merchants, /webhooks/{{merchant}})"
        )
        await server.serve()
        return 0
    finally:
        await pool.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="catalogmesh-demo")
    parser.add_argument(
        "--dsn",
        default=os.environ.get(DSN_ENV, DEFAULT_DSN),
        help=f"database DSN (default: ${DSN_ENV} or the local demo DB)",
    )
    parser.add_argument("--once", action="store_true", help="report and exit")
    parser.add_argument(
        "--keep-data",
        action="store_true",
        help="do not reset the schema on start",
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(_demo(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
