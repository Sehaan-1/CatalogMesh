"""Streaming chunked CSV ingestor for supermarket catalogs.

``iter_row_chunks`` is a generator: the file is read once, ``chunk_size`` rows
live in memory at a time — a 50k+ SKU export costs the same as a 500-row one
(My Planning 008). Every row is validated inline against its contract; malformed
rows are classified into ``dlq_records`` inside the same chunk transaction
while valid rows enqueue normally — one bad row can never fail the batch, and
the exact DLQ counts are visible immediately, without waiting for the worker.
"""

import csv
import hashlib
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
from pydantic import ValidationError

from catalogmesh.contracts import LATEST_VERSION, get_model
from catalogmesh.contracts.base import CanonicalModel
from catalogmesh.db.repo import BatchRow, DlqErrorType, enqueue_payload_batch, insert_dlq
from catalogmesh.transports.base import BasePartnerAdapter, IngestReport, Transport
from catalogmesh.worker.classify import classify_validation_error, format_validation_error

DEFAULT_CHUNK_SIZE = 500

CsvRow = dict[str, str | None]


def iter_row_chunks(path: Path, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> Iterator[list[CsvRow]]:
    """Yield the CSV as lists of at most ``chunk_size`` normalized dict rows.

    Rows with no header (None keys from extra columns) are dropped; missing
    values stay ``None`` so contract validation sees — and classifies — them.
    """
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        chunk: list[CsvRow] = []
        for raw in reader:
            row: CsvRow = {key: value for key, value in raw.items() if key is not None}
            chunk.append(row)
            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []
        if chunk:
            yield chunk


class CsvIngestor(BasePartnerAdapter):
    """Chunked, constant-memory ingest of a partner CSV export."""

    def __init__(
        self,
        *,
        pool: asyncpg.Pool,
        merchant_id: str,
        contract_version: int = LATEST_VERSION,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        super().__init__(pool=pool, merchant_id=merchant_id, vertical="supermarket")
        self.contract_version = contract_version
        self.chunk_size = chunk_size
        self._now = clock or (lambda: datetime.now(UTC))

    @property
    def transport(self) -> Transport:
        return "csv"

    async def ingest_file(self, path: Path) -> IngestReport:
        """Stream the whole file chunk by chunk; one run links every payload."""
        report = IngestReport()
        model_cls = get_model(self.vertical, self.contract_version)
        source_ts = self._now()
        async with self.pool.acquire() as conn:
            run_id = await self.open_run(conn)
            for chunk in iter_row_chunks(path, chunk_size=self.chunk_size):
                report.absorb(await self._ingest_chunk(conn, run_id, chunk, model_cls, source_ts))
        return report

    async def _ingest_chunk(
        self,
        conn: asyncpg.Connection,
        run_id: int,
        chunk: list[CsvRow],
        model_cls: type[CanonicalModel],
        source_ts: datetime,
    ) -> IngestReport:
        report = IngestReport()
        classified: dict[str, tuple[DlqErrorType, str]] = {}
        rows: list[BatchRow] = []
        for row in chunk:
            key = self._row_key(row)
            rows.append(BatchRow(payload=row, idempotency_key=key, source_updated_at=source_ts))
            try:
                model_cls.model_validate(row)
            except ValidationError as exc:
                classified[key] = (
                    classify_validation_error(exc),
                    format_validation_error(exc),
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

        for key, (error_type, detail) in classified.items():
            payload_id = result.created.get(key)
            if payload_id is None:
                # Duplicate delivery: its DLQ record already exists (idempotent).
                continue
            await insert_dlq(
                conn,
                payload_id=payload_id,
                merchant_id=self.merchant_id,
                error_type=error_type,
                error_detail=detail,
            )
            report.dlq += 1
        return report

    def _row_key(self, row: CsvRow) -> str:
        """Content hash: re-uploading an unchanged file is a no-op; a changed
        row gets a fresh key and flows through as a new event."""
        canonical = json.dumps(row, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        return f"csv:{self.merchant_id}:{digest}"


__all__ = ["CsvIngestor", "DEFAULT_CHUNK_SIZE", "CsvRow", "iter_row_chunks"]
