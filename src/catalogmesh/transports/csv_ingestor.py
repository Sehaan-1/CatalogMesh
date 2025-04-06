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
from dataclasses import dataclass, field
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


@dataclass(frozen=True)
class RowValidationError:
    """One malformed CSV row, identified by its 1-based file line number.

    The header occupies line 1, so the first data row is row 2 — numbers
    match what a partner sees opening the file in a spreadsheet.
    """

    row_number: int
    error_type: str
    detail: str

    def as_dict(self) -> dict[str, object]:
        return {
            "row_number": self.row_number,
            "error_type": self.error_type,
            "detail": self.detail,
        }


@dataclass
class CsvValidationReport:
    """Outcome of validating a CSV file without ingesting it (no DB writes)."""

    path: str
    vertical: str
    contract_version: int
    total_rows: int = 0
    valid_rows: int = 0
    errors: list[RowValidationError] = field(default_factory=list)

    @property
    def invalid_rows(self) -> int:
        return len(self.errors)

    @property
    def is_valid(self) -> bool:
        return not self.errors

    def as_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "vertical": self.vertical,
            "contract_version": self.contract_version,
            "total_rows": self.total_rows,
            "valid_rows": self.valid_rows,
            "invalid_rows": self.invalid_rows,
            "is_valid": self.is_valid,
            "errors": [error.as_dict() for error in self.errors],
        }


def _iter_row_validations(
    path: Path,
    model_cls: type[CanonicalModel],
) -> Iterator[tuple[int, bool, RowValidationError | None]]:
    """Stream rows one at a time, yielding ``(row_number, is_data_row, error)``.

    Constant memory in the file size: one row lives at a time, mirroring
    ``iter_row_chunks`` normalization (rows are validated exactly as ingest
    would see them).
    """
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            yield (
                1,
                False,
                RowValidationError(1, DlqErrorType.SCHEMA_MISMATCH.value, "missing header row"),
            )
            return
        for row_number, raw in enumerate(reader, start=2):
            row: CsvRow = {key: value for key, value in raw.items() if key is not None}
            try:
                model_cls.model_validate(row)
            except ValidationError as exc:
                yield (
                    row_number,
                    True,
                    RowValidationError(
                        row_number,
                        classify_validation_error(exc).value,
                        format_validation_error(exc),
                    ),
                )
            else:
                yield row_number, True, None


def iter_validation_errors(
    path: Path,
    *,
    vertical: str = "supermarket",
    contract_version: int = LATEST_VERSION,
) -> Iterator[RowValidationError]:
    """Yield one ``RowValidationError`` per malformed row, streaming the file."""
    model_cls = get_model(vertical, contract_version)
    for _row_number, _is_data, error in _iter_row_validations(path, model_cls):
        if error is not None:
            yield error


def validate_csv_file(
    path: Path,
    *,
    vertical: str = "supermarket",
    contract_version: int = LATEST_VERSION,
) -> CsvValidationReport:
    """Validate every row against the contract; write nothing anywhere.

    Lets partners fix a malformed feed before it creates an ingestion run
    and DLQ records. Raises ``FileNotFoundError``/``ValueError`` (unknown
    vertical or contract version) exactly as ``path.open``/``get_model`` do.
    """
    model_cls = get_model(vertical, contract_version)
    report = CsvValidationReport(
        path=str(path), vertical=vertical, contract_version=contract_version
    )
    for _row_number, is_data, error in _iter_row_validations(path, model_cls):
        if not is_data:
            if error is not None:
                report.errors.append(error)
            continue
        report.total_rows += 1
        if error is None:
            report.valid_rows += 1
        else:
            report.errors.append(error)
    return report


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


__all__ = [
    "CsvIngestor",
    "CsvRow",
    "CsvValidationReport",
    "DEFAULT_CHUNK_SIZE",
    "RowValidationError",
    "iter_row_chunks",
    "iter_validation_errors",
    "validate_csv_file",
]
