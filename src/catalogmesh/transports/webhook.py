"""Push webhook receiver: HMAC-authenticated, replay-checked, non-blocking 202.

Flow per request (order matters — cheap, body-independent checks first):

1. ``X-Signature`` = ``sha256=<hex>`` HMAC-SHA256 over the raw body — constant
   time compare, 401 on mismatch (tampered payloads never reach parsing),
2. ``X-Timestamp`` unix seconds inside the replay window — 401 otherwise,
3. body must be a JSON object — 400,
4. merchant must exist — 404,
5. one transactional enqueue (raw_payloads + ingestion_jobs) — 202.

The 202 means "persisted, not processed": validation and canonical apply happen
asynchronously in the worker, which keeps the receiver non-blocking
for partners (My Planning 008).
"""

import hashlib
import hmac
import json
import time
from collections.abc import Callable
from datetime import UTC, datetime

import asyncpg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from catalogmesh.contracts import LATEST_VERSION
from catalogmesh.db.repo import enqueue_payload, start_run

SIGNATURE_HEADER = "X-Signature"
TIMESTAMP_HEADER = "X-Timestamp"
VERSION_HEADER = "X-Contract-Version"


def sign_body(body: bytes, *, secret: bytes) -> str:
    """Partner-side helper: compute the signature header for a body."""
    digest = hmac.new(secret, body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_signature(body: bytes, header: str | None, *, secret: bytes) -> bool:
    """Constant-time HMAC-SHA256 check; accepts ``sha256=<hex>`` or bare hex."""
    if not header:
        return False
    provided = header.removeprefix("sha256=")
    expected = hmac.new(secret, body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(provided, expected)


def parse_replay_timestamp(
    timestamp_header: str | None, *, now: float, window_seconds: int
) -> datetime | None:
    """Return the event time when the header is present and inside ±window,
    else ``None`` (missing, unparsable, or stale — a replay attempt)."""
    if timestamp_header is None:
        return None
    try:
        timestamp = int(timestamp_header)
    except ValueError:
        return None
    if abs(now - timestamp) > window_seconds:
        return None
    return datetime.fromtimestamp(timestamp, tz=UTC)


def create_webhook_app(
    *,
    pool: asyncpg.Pool,
    secret: bytes,
    replay_window_seconds: int = 300,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    """Build the FastAPI receiver bound to a pool and a shared secret."""
    app = FastAPI(title="CatalogMesh webhook receiver")

    @app.post("/webhooks/{merchant_id}")
    async def receive_webhook(merchant_id: str, request: Request) -> JSONResponse:
        body = await request.body()

        if not verify_signature(body, request.headers.get(SIGNATURE_HEADER), secret=secret):
            return JSONResponse({"detail": "invalid or missing signature"}, status_code=401)

        event_time = parse_replay_timestamp(
            request.headers.get(TIMESTAMP_HEADER),
            now=clock(),
            window_seconds=replay_window_seconds,
        )
        if event_time is None:
            return JSONResponse(
                {"detail": "missing, unparsable, or stale timestamp"}, status_code=401
            )

        try:
            payload = json.loads(body)
        except ValueError:
            payload = None
        if not isinstance(payload, dict):
            return JSONResponse({"detail": "body must be a JSON object"}, status_code=400)

        version_header = request.headers.get(VERSION_HEADER, "1")
        try:
            contract_version = int(version_header)
        except ValueError:
            contract_version = 0
        if not 1 <= contract_version <= LATEST_VERSION:
            return JSONResponse(
                {"detail": f"X-Contract-Version must be 1..{LATEST_VERSION}"},
                status_code=400,
            )

        # The signed timestamp is the partner's event time: it doubles as the
        # watermark input and the replay check (one header, two jobs).
        idempotency_key = f"wh:{merchant_id}:{hashlib.sha256(body).hexdigest()}"

        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                "SELECT 1 FROM merchants WHERE merchant_id = $1", merchant_id
            )
            if exists is None:
                return JSONResponse({"detail": "unknown merchant"}, status_code=404)
            run_id = await start_run(conn, merchant_id=merchant_id, source="webhook")
            result = await enqueue_payload(
                conn,
                merchant_id=merchant_id,
                payload=payload,
                idempotency_key=idempotency_key,
                source_updated_at=event_time,
                contract_version=contract_version,
                run_id=run_id,
            )
        return JSONResponse(
            {
                "status": "accepted",
                "payload_id": result.payload_id,
                "duplicate": not result.created,
            },
            status_code=202,
        )

    return app
