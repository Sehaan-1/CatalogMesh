"""Payload-status lookup: repo query + authenticated HTTP endpoint.

Callers get a payload_id back from the 202 webhook accept; these tests pin
that they can poll that id to learn pending / processed / dlq without ever
receiving the stored raw payload by default.
"""

import time

import httpx
from httpx import ASGITransport

from catalogmesh.db.repo import get_payload_status
from catalogmesh.observability import create_app, sign_payload_status_request
from tests.conftest import enqueue, process_one, seed_merchant, ts

SECRET = b"whsec-status"
MERCHANT = "m-status"

GOOD = {
    "product_code": "NDC-9",
    "name": "Aspirin",
    "rx_required": False,
    "active_ingredient": "aspirin",
    "dosage": "100mg",
    "price": "4.20",
}
BAD = {**GOOD, "dosage": "5 tablets"}  # unit not in mg|mcg|g|ml|iu -> DLQ


async def _get(app, payload_id: int, headers: dict[str, str] | None = None) -> httpx.Response:
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://status.test") as client:
        return await client.get(f"/webhooks/payloads/{payload_id}", headers=headers or {})


def _bearer(secret: bytes = SECRET) -> dict[str, str]:
    return {"Authorization": f"Bearer {secret.decode()}"}


async def _seed_pending(pool, payload: dict, key: str) -> int:
    await seed_merchant(pool, merchant_id=MERCHANT, vertical="pharmacy")
    result = await enqueue(
        pool, payload, idempotency_key=key, source_updated_at=ts(1), merchant_id=MERCHANT
    )
    return result.payload_id


async def test_repo_lookup_pending_hides_raw_payload_by_default(pool) -> None:
    payload_id = await _seed_pending(pool, GOOD, "status-pending")
    async with pool.acquire() as conn:
        status = await get_payload_status(conn, payload_id)
        with_payload = await get_payload_status(conn, payload_id, include_payload=True)
    assert status is not None
    assert status.status == "pending"
    assert status.job_status == "pending"
    assert status.pending is True and status.processed is False and status.in_dlq is False
    assert status.payload is None
    assert "payload" not in status.as_dict()
    assert with_payload is not None and with_payload.payload == GOOD
    assert with_payload.as_dict(include_payload=True)["payload"] == GOOD


async def test_repo_lookup_processed_and_dlq(pool) -> None:
    good_id = await _seed_pending(pool, GOOD, "status-good")
    assert await process_one(pool) == "applied"
    async with pool.acquire() as conn:
        processed = await get_payload_status(conn, good_id)
    assert processed is not None and processed.status == "processed"
    assert processed.processed is True and processed.job_status == "done"

    bad_id = await _seed_pending(pool, BAD, "status-bad")
    assert await process_one(pool) == "dlq"
    async with pool.acquire() as conn:
        dlq = await get_payload_status(conn, bad_id)
        unknown = await get_payload_status(conn, 999_999)
    assert unknown is None
    assert dlq is not None and dlq.status == "dlq" and dlq.in_dlq is True
    assert dlq.as_dict()["error_type"] == "SCHEMA_MISMATCH"
    assert dlq.as_dict()["dlq"]["error_detail"]


async def test_endpoint_requires_auth_and_hides_payload(pool) -> None:
    payload_id = await _seed_pending(pool, GOOD, "status-http")
    app = await create_app(pool, SECRET)

    assert (await _get(app, payload_id)).status_code == 401
    assert (await _get(app, payload_id, {"Authorization": "Bearer wrong"})).status_code == 401
    assert (await _get(app, payload_id, {"X-Api-Key": "wrong"})).status_code == 401

    ok = await _get(app, payload_id, _bearer())
    assert ok.status_code == 200
    body = ok.json()
    assert body["payload_id"] == payload_id
    assert body["status"] == "pending" and body["job_status"] == "pending"
    assert "payload" not in body
    assert GOOD["product_code"] not in ok.text

    api_key = await _get(app, payload_id, {"X-Api-Key": SECRET.decode()})
    assert api_key.status_code == 200

    opted_in = await _get(app, payload_id, {**_bearer(), "X-Test": "1"})
    assert "payload" not in opted_in.json()


async def test_endpoint_accepts_hmac_signature_and_rejects_stale(pool) -> None:
    payload_id = await _seed_pending(pool, GOOD, "status-hmac")
    app = await create_app(pool, SECRET)
    now = int(time.time())
    headers = {
        "X-Signature": sign_payload_status_request(payload_id, now, secret=SECRET),
        "X-Timestamp": str(now),
    }
    assert (await _get(app, payload_id, headers)).status_code == 200
    stale = int(time.time()) - 10_000
    stale_headers = {
        "X-Signature": sign_payload_status_request(payload_id, stale, secret=SECRET),
        "X-Timestamp": str(stale),
    }
    assert (await _get(app, payload_id, stale_headers)).status_code == 401


async def test_endpoint_reports_processed_dlq_and_404(pool) -> None:
    good_id = await _seed_pending(pool, GOOD, "status-http-good")
    assert await process_one(pool) == "applied"
    bad_id = await _seed_pending(pool, BAD, "status-http-bad")
    assert await process_one(pool) == "dlq"
    app = await create_app(pool, SECRET)

    processed = await _get(app, good_id, _bearer())
    assert processed.json()["status"] == "processed"
    dlq = await _get(app, bad_id, _bearer())
    assert dlq.json()["status"] == "dlq" and dlq.json()["in_dlq"] is True
    assert dlq.json()["error_type"] == "SCHEMA_MISMATCH"
    assert (await _get(app, 999_999, _bearer())).status_code == 404
    # Unauthenticated probes cannot distinguish unknown ids.
    assert (await _get(app, 999_999)).status_code == 401
