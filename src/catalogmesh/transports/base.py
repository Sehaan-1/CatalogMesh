"""Shared seam for the three ingestion transports.

Every adapter turns one transport's partner input into idempotent
enqueues, opens an ``ingestion_runs`` row typed by its transport, and reports
the same count shape. Validation policy differs per transport (My Planning 008):
webhooks and polls are non-blocking and let the worker classify; the CSV
stream isolates malformed rows inline so a batch can never fail.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Literal

import asyncpg

from catalogmesh.db.repo import start_run

Transport = Literal["webhook", "poll", "csv"]


@dataclass
class IngestReport:
    """Transport-agnostic counts for one ingest call."""

    accepted: int = 0  # new payloads enqueued
    duplicates: int = 0  # idempotent no-ops (same content already logged)
    rejected: int = 0  # transport-level rejections (auth, replay window, bad rows)
    dlq: int = 0  # rows isolated into dlq_records at ingest time

    def absorb(self, other: "IngestReport") -> None:
        self.accepted += other.accepted
        self.duplicates += other.duplicates
        self.rejected += other.rejected
        self.dlq += other.dlq


class BasePartnerAdapter(ABC):
    """Base class shared by webhook, poller, and CSV ingestor."""

    def __init__(self, *, pool: asyncpg.Pool, merchant_id: str, vertical: str) -> None:
        self.pool = pool
        self.merchant_id = merchant_id
        self.vertical = vertical

    @property
    @abstractmethod
    def transport(self) -> Transport:
        """Maps to ``ingestion_runs.source`` (enforced by the schema CHECK)."""

    async def open_run(self, conn: asyncpg.Connection) -> int:
        """Open an ingestion_runs row linking every payload of this call."""
        return await start_run(conn, merchant_id=self.merchant_id, source=self.transport)
