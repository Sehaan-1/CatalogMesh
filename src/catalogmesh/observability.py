"""The platform's HTTP surface: webhooks plus the operational endpoints.

``create_app`` composes the existing webhook app with:

- ``GET /metrics``  — Prometheus text exposition from the in-process
  registry (My Planning 011: scrape-friendly, zero new dependencies),
- ``GET /health/merchants`` — per-merchant freshness/queue/DLQ JSON, the
  exact view an on-call page or uptime probe consumes.
"""

from typing import Any

import asyncpg
from fastapi import FastAPI, Response
from fastapi.responses import PlainTextResponse

from catalogmesh.health import (
    DEFAULT_MAX_AGE_SECONDS,
    catalog_freshness_p95,
    merchant_health,
)
from catalogmesh.metrics import CATALOG_FRESHNESS_P95_SECONDS, REGISTRY
from catalogmesh.transports.webhook import create_webhook_app


async def create_app(
    pool: asyncpg.Pool,
    secret: bytes,
    *,
    replay_window_seconds: int = 300,
    max_age_seconds: float = DEFAULT_MAX_AGE_SECONDS,
) -> FastAPI:
    """Webhook app + operational endpoints sharing one pool and config."""
    app = create_webhook_app(
        pool=pool,
        secret=secret,
        replay_window_seconds=replay_window_seconds,
    )

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> Response:
        CATALOG_FRESHNESS_P95_SECONDS.set(await catalog_freshness_p95(pool))
        return Response(
            content=REGISTRY.render(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.get("/health/merchants")
    async def health() -> dict[str, Any]:
        async with pool.acquire() as conn:
            merchants = await merchant_health(conn, max_age_seconds=max_age_seconds)
        return {
            "max_age_seconds": max_age_seconds,
            "merchants": [m.as_dict() for m in merchants],
            "all_fresh": all(m.fresh for m in merchants),
        }

    return app


__all__ = ["DEFAULT_MAX_AGE_SECONDS", "create_app"]
