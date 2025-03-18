"""Paginated REST poller for restaurant POS feeds.

Every page fetch goes through the adaptive token bucket, then through a
tenacity retry loop that raises :class:`RetryableHttpStatusError` carrying the
response so ``wait_exception`` can honor its ``Retry-After`` header on 429/503.
Items are content-hash deduplicated and bulk-enqueued per page (My Planning 008).
"""

import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import asyncpg
import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exception,
)

from catalogmesh.contracts import LATEST_VERSION
from catalogmesh.db.repo import BatchRow, enqueue_payload_batch
from catalogmesh.transports.base import BasePartnerAdapter, IngestReport, Transport
from catalogmesh.transports.ratelimit import TokenBucket

RETRYABLE_STATUSES = frozenset({429, 503})


class RetryableHttpStatusError(Exception):
    """429/503 carrying the response so the wait strategy can read Retry-After."""

    def __init__(self, response: httpx.Response) -> None:
        self.response = response
        super().__init__(f"retryable status {response.status_code}")


class PollError(RuntimeError):
    """The partner API answered with something the poller cannot consume."""


def retry_after_seconds(exc: BaseException) -> float:
    """tenacity wait predicate: honor Retry-After (delta-seconds or HTTP-date)."""
    if not isinstance(exc, RetryableHttpStatusError):
        return 1.0
    header = exc.response.headers.get("Retry-After")
    if header is None:
        return 1.0
    try:
        return max(0.0, float(header))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(header)
    except (TypeError, ValueError):
        return 1.0
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - datetime.now(UTC)).total_seconds())


class RestPoller(BasePartnerAdapter):
    """GET successive ``?page=N`` pages until an empty array; enqueue all items."""

    def __init__(
        self,
        *,
        pool: asyncpg.Pool,
        merchant_id: str,
        base_url: str,
        client: httpx.AsyncClient,
        limiter: TokenBucket,
        contract_version: int = LATEST_VERSION,
        max_attempts: int = 4,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        super().__init__(pool=pool, merchant_id=merchant_id, vertical="restaurant")
        self.base_url = base_url
        self.client = client
        self.limiter = limiter
        self.contract_version = contract_version
        self.max_attempts = max_attempts
        self._sleep = sleep

    @property
    def transport(self) -> Transport:
        return "poll"

    async def _get_page(self, page: int) -> httpx.Response:
        """One page with Retry-After-aware retries; raises on exhausted 429/503."""
        retrying = AsyncRetrying(
            retry=retry_if_exception_type(RetryableHttpStatusError),
            wait=wait_exception(retry_after_seconds),
            stop=stop_after_attempt(self.max_attempts),
            reraise=True,
            sleep=self._sleep,
        )
        response: httpx.Response | None = None
        async for attempt in retrying:
            with attempt:
                await self.limiter.acquire()
                response = await self.client.get(self.base_url, params={"page": page})
                if response.status_code in RETRYABLE_STATUSES:
                    self.limiter.penalize()
                    raise RetryableHttpStatusError(response)
                if response.status_code < 400:
                    self.limiter.reward()
        # Tenacity only exits the loop after a successful attempt; retries
        # continue inside it and exhaustion re-raises the original error.
        assert response is not None
        return response

    async def poll(self) -> IngestReport:
        """Fetch every page and enqueue its items; empty page ends the run."""
        report = IngestReport()
        source_ts = datetime.now(UTC)
        async with self.pool.acquire() as conn:
            run_id = await self.open_run(conn)
            page = 1
            while True:
                response = await self._get_page(page)
                if response.status_code != 200:
                    raise PollError(
                        f"GET {self.base_url} page {page} -> HTTP {response.status_code}"
                    )
                try:
                    items = response.json()
                except ValueError as exc:
                    raise PollError(f"page {page} is not valid JSON") from exc
                if not isinstance(items, list):
                    raise PollError(f"page {page} is not a JSON array")
                if not items:
                    break
                report.absorb(await self._enqueue_items(conn, run_id, items, source_ts))
                page += 1
        return report

    async def _enqueue_items(
        self,
        conn: asyncpg.Connection,
        run_id: int,
        items: list[Any],
        source_ts: datetime,
    ) -> IngestReport:
        report = IngestReport()
        rows: list[BatchRow] = []
        for item in items:
            if not isinstance(item, dict):
                report.rejected += 1
                continue
            rows.append(
                BatchRow(
                    payload=item,
                    idempotency_key=self._item_key(item),
                    source_updated_at=source_ts,
                )
            )
        result = await enqueue_payload_batch(
            conn,
            merchant_id=self.merchant_id,
            contract_version=self.contract_version,
            rows=rows,
            run_id=run_id,
        )
        report.accepted = len(result.created)
        report.duplicates = len(rows) - len(result.created)
        return report

    def _item_key(self, item: dict[str, Any]) -> str:
        """Content hash: unchanged re-fetches dedup, changed items re-enqueue."""
        canonical = json.dumps(item, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        return f"poll:{self.merchant_id}:{digest}"
