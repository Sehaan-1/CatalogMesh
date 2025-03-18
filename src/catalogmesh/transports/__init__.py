"""Ingestion transports: webhook receiver, REST poller, streaming CSV ingestor."""

from catalogmesh.transports.base import BasePartnerAdapter, IngestReport, Transport
from catalogmesh.transports.csv_ingestor import CsvIngestor, iter_row_chunks
from catalogmesh.transports.poller import (
    PollError,
    RestPoller,
    RetryableHttpStatusError,
    retry_after_seconds,
)
from catalogmesh.transports.ratelimit import TokenBucket
from catalogmesh.transports.webhook import (
    create_webhook_app,
    parse_replay_timestamp,
    sign_body,
    verify_signature,
)

__all__ = [
    "BasePartnerAdapter",
    "CsvIngestor",
    "IngestReport",
    "PollError",
    "RestPoller",
    "RetryableHttpStatusError",
    "TokenBucket",
    "Transport",
    "create_webhook_app",
    "iter_row_chunks",
    "parse_replay_timestamp",
    "retry_after_seconds",
    "sign_body",
    "verify_signature",
]
