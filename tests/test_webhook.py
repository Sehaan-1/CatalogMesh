"""Contract tests for the HMAC webhook receiver: tampered payloads, replay
timestamps, and the non-blocking 202 persist path."""

import json
import time
from typing import Any

import httpx
from httpx import ASGITransport

from catalogmesh.transports import create_webhook_app, sign_body
from tests.conftest import seed_merchant

SECRET = b"whsec-unit-test"
MERCHANT = "m-pharm"

PHARMACY_PAYLOAD: dict[str, Any] = {
    "product_code": "NDC-0071-0406-23",
    "name": "Ibuprofen 200mg Tablets",
    "rx_required": False,
    "active_ingredient": "ibuprofen",
    "dosage": "200mg",
    "price": "8.99",
}


def _body(payload: dict[str, Any] | None = None) -> bytes:
    return json.dumps(payload or PHARMACY_PAYLOAD).encode()


async def _post(
    app,
    body: bytes,
    *,
    signature: str | None = None,
    drop_signature: bool = False,
    ts: int | None = None,
    version: int | None = None,
    merchant_id: str = MERCHANT,
) -> httpx.Response:
    headers: dict[str, str] = {}
    if not drop_signature:
        headers["X-Signature"] = (
            signature if signature is not None else sign_body(body, secret=SECRET)
        )
    headers["X-Timestamp"] = str(ts if ts is not None else int(time.time()))
    if version is not None:
        headers["X-Contract-Version"] = str(version)
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://wh.test") as client:
        return await client.post(f"/webhooks/{merchant_id}", content=body, headers=headers)


async def test_valid_signature_accepted_202_and_persists(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET)

    response = await _post(app, _body())

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert data["duplicate"] is False

    async with pool.acquire() as conn:
        payload = await conn.fetchrow(
            "SELECT payload, contract_version, vertical FROM raw_payloads"
        )
        job = await conn.fetchrow("SELECT status, attempts FROM ingestion_jobs")
        run = await conn.fetchrow("SELECT source FROM ingestion_runs")
    # 202 = persisted, NOT processed: the job waits for the worker
    assert dict(payload["payload"]) == PHARMACY_PAYLOAD
    assert payload["contract_version"] == 1  # default when header omitted
    assert payload["vertical"] == "pharmacy"
    assert job["status"] == "pending"
    assert job["attempts"] == 0
    assert run["source"] == "webhook"


async def test_tampered_body_rejected_before_parsing(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET)
    original = _body()
    signature = sign_body(original, secret=SECRET)
    tampered = _body({**PHARMACY_PAYLOAD, "price": "0.01"})

    response = await _post(app, tampered, signature=signature)

    assert response.status_code == 401
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0
        assert await conn.fetchval("SELECT count(*) FROM ingestion_runs") == 0


async def test_missing_or_wrong_signature_rejected(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET)
    body = _body()

    missing = await _post(app, body, drop_signature=True)
    wrong_secret = await _post(app, body, signature=sign_body(body, secret=b"not-the-secret"))

    assert missing.status_code == 401
    assert wrong_secret.status_code == 401
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0


async def test_stale_and_future_timestamps_rejected_as_replay(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET, replay_window_seconds=300)
    body = _body()
    now = int(time.time())

    stale = await _post(app, body, ts=now - 400)
    future = await _post(app, body, ts=now + 400)

    assert stale.status_code == 401
    assert future.status_code == 401
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0


async def test_timestamp_inside_window_accepted(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET, replay_window_seconds=300)
    response = await _post(app, _body(), ts=int(time.time()) - 120)
    assert response.status_code == 202


async def test_unknown_merchant_rejected_404(pool) -> None:
    app = create_webhook_app(pool=pool, secret=SECRET)
    response = await _post(app, _body(), merchant_id="m-ghost")
    assert response.status_code == 404
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0


async def test_malformed_json_rejected_400(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET)
    response = await _post(app, b"{not json")
    assert response.status_code == 400
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 0


async def test_contract_version_out_of_range_rejected_400(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET)
    response = await _post(app, _body(), version=99)
    assert response.status_code == 400
    response_ok = await _post(app, _body(), version=1)
    assert response_ok.status_code == 202


async def test_duplicate_delivery_is_noop_with_duplicate_flag(pool) -> None:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    app = create_webhook_app(pool=pool, secret=SECRET)
    body = _body()
    ts = int(time.time())

    first = await _post(app, body, ts=ts)
    second = await _post(app, body, ts=ts)

    assert first.status_code == second.status_code == 202
    assert first.json()["duplicate"] is False
    assert second.json()["duplicate"] is True
    assert second.json()["payload_id"] == first.json()["payload_id"]
    async with pool.acquire() as conn:
        assert await conn.fetchval("SELECT count(*) FROM raw_payloads") == 1
        assert await conn.fetchval("SELECT count(*) FROM ingestion_jobs") == 1
