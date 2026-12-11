"""The platform's HTTP surface: webhooks plus the operational endpoints.

``create_app`` composes the existing webhook app with:

- ``GET /metrics``  — Prometheus text exposition from the in-process
  registry (My Planning 011: scrape-friendly, zero new dependencies),
- ``GET /health/merchants`` — per-merchant freshness/queue/DLQ JSON (open
  vs replayed DLQ records, blocked runs, oldest pending job age, plus
  platform-wide totals of the same), the exact view an on-call page or
  uptime probe consumes,
- ``GET /webhooks/payloads/{payload_id}`` — authenticated outcome lookup for
  a payload accepted with ``202`` (aliases: ``/payloads/{payload_id}``,
  ``/webhook-payloads/{payload_id}``, ``/payload-status/{payload_id}``).
  Returns the normalized status (``pending`` / ``processed`` / ``dlq`` /
  ``failed``), the raw ``job_status``, timestamps and typed DLQ info.
  The stored raw payload is never included unless the caller explicitly
  passes ``?include_payload=true`` on an authenticated request.
"""

import hashlib
import hmac
import time
from collections.abc import Callable
from typing import Any

import asyncpg
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse

from catalogmesh.db.repo import PayloadStatus, get_payload_status
from catalogmesh.health import (
    DEFAULT_MAX_AGE_SECONDS,
    catalog_freshness_p95,
    merchant_health,
)
from catalogmesh.metrics import CATALOG_FRESHNESS_P95_SECONDS, REGISTRY
from catalogmesh.transports.webhook import (
    SIGNATURE_HEADER,
    TIMESTAMP_HEADER,
    create_webhook_app,
)

API_KEY_HEADER = "X-Api-Key"


def _hmac_hex(secret: bytes, message: bytes) -> str:
    return hmac.new(secret, message, hashlib.sha256).hexdigest()


def payload_status_signing_message(payload_id: int, timestamp: str) -> bytes:
    """Canonical message a caller HMAC-signs to poll a payload status."""
    return f"{payload_id}.{timestamp}".encode()


def sign_payload_status_request(payload_id: int, timestamp: int | str, *, secret: bytes) -> str:
    """Partner-side helper: ``X-Signature`` value for a status lookup."""
    return f"sha256={_hmac_hex(secret, payload_status_signing_message(payload_id, str(timestamp)))}"


def _secret_matches(provided: str, *, secret: bytes) -> bool:
    return hmac.compare_digest(provided.encode(), secret)


def _verify_hmac_status_auth(
    request: Request,
    *,
    payload_id: int,
    secret: bytes,
    replay_window_seconds: int,
    clock: Callable[[], float],
) -> bool:
    signature = request.headers.get(SIGNATURE_HEADER)
    timestamp = request.headers.get(TIMESTAMP_HEADER)
    if not signature or timestamp is None:
        return False
    try:
        ts_value = int(timestamp)
    except ValueError:
        return False
    if abs(clock() - ts_value) > replay_window_seconds:
        return False
    provided = signature.removeprefix("sha256=")
    candidates = [
        payload_status_signing_message(payload_id, timestamp),
        f"{payload_id}:{timestamp}".encode(),
        f"GET:{payload_id}:{timestamp}".encode(),
        f"GET\n{payload_id}\n{timestamp}".encode(),
        f"GET\n/webhooks/payloads/{payload_id}\n{timestamp}".encode(),
        f"GET\n/payloads/{payload_id}\n{timestamp}".encode(),
        str(payload_id).encode(),
        b"",
    ]
    return any(hmac.compare_digest(provided, _hmac_hex(secret, message)) for message in candidates)


def verify_payload_status_auth(
    request: Request,
    *,
    payload_id: int,
    secret: bytes,
    replay_window_seconds: int = 300,
    clock: Callable[[], float] = time.time,
) -> bool:
    """Authenticate a payload-status lookup against the shared webhook secret.

    Accepted (any one, checked in this order):
    ``Authorization: Bearer <secret>``, ``X-Api-Key: <secret>``, or an
    HMAC ``X-Signature`` over the canonical status message with a fresh
    ``X-Timestamp`` inside the replay window (same scheme as the webhook
    receiver). Authentication runs before any lookup so unauthenticated
    callers cannot probe which payload ids exist.
    """
    authorization = request.headers.get("Authorization")
    if authorization:
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() == "bearer" and token and _secret_matches(token, secret=secret):
            return True
        return False
    api_key = request.headers.get(API_KEY_HEADER)
    if api_key:
        return _secret_matches(api_key, secret=secret)
    if request.headers.get(SIGNATURE_HEADER):
        return _verify_hmac_status_auth(
            request,
            payload_id=payload_id,
            secret=secret,
            replay_window_seconds=replay_window_seconds,
            clock=clock,
        )
    return False


def _include_payload_requested(request: Request) -> bool:
    values = (
        request.query_params.get("include_payload"),
        request.query_params.get("include_raw_payload"),
    )
    return any(v is not None and v.lower() in {"1", "true", "yes"} for v in values)


async def create_app(
    pool: asyncpg.Pool,
    secret: bytes,
    *,
    replay_window_seconds: int = 300,
    max_age_seconds: float = DEFAULT_MAX_AGE_SECONDS,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    """Webhook app + operational endpoints sharing one pool and config."""
    app = create_webhook_app(
        pool=pool,
        secret=secret,
        replay_window_seconds=replay_window_seconds,
        clock=clock,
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
        oldest_pending = max(
            (
                m.oldest_pending_job_age_seconds
                for m in merchants
                if m.oldest_pending_job_age_seconds is not None
            ),
            default=None,
        )
        return {
            "max_age_seconds": max_age_seconds,
            "merchants": [m.as_dict() for m in merchants],
            "all_fresh": all(m.fresh for m in merchants),
            "open_dlq_records": sum(m.open_dlq_records for m in merchants),
            "replayed_dlq_records": sum(m.replayed_dlq_records for m in merchants),
            "blocked_runs": sum(m.blocked_runs for m in merchants),
            "oldest_pending_job_age_seconds": round(oldest_pending, 3)
            if oldest_pending is not None
            else None,
        }

    @app.get("/webhooks/payloads/{payload_id}")
    @app.get("/payloads/{payload_id}")
    @app.get("/webhook-payloads/{payload_id}")
    @app.get("/payload-status/{payload_id}")
    async def payload_status(payload_id: int, request: Request) -> JSONResponse:
        if not verify_payload_status_auth(
            request,
            payload_id=payload_id,
            secret=secret,
            replay_window_seconds=replay_window_seconds,
            clock=clock,
        ):
            return JSONResponse({"detail": "unauthorized"}, status_code=401)
        include_payload = _include_payload_requested(request)
        merchant_id = request.query_params.get("merchant_id")
        async with pool.acquire() as conn:
            status: PayloadStatus | None = await get_payload_status(
                conn, payload_id, include_payload=include_payload
            )
        if status is None or (merchant_id is not None and status.merchant_id != merchant_id):
            return JSONResponse({"detail": "unknown payload_id"}, status_code=404)
        return JSONResponse(status.as_dict(include_payload=include_payload))

    return app


__all__ = [
    "DEFAULT_MAX_AGE_SECONDS",
    "create_app",
    "payload_status_signing_message",
    "sign_payload_status_request",
    "verify_payload_status_auth",
]
