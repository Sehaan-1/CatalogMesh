# My Planning 008 — Ingestion transports: HMAC webhooks, adaptive polling, streaming CSV

## Context & problem statement

Three partner realities, one ingestion platform:

1. **Pharmacy pushes** — events arrive whenever the partner wants; the
   receiver must authenticate them, stop replays, and answer fast (partners
   treat slow 200s as failures and retry → duplicate storms).
2. **Restaurant POS is polled** — paginated REST, rate-limited, often
   misconfigured: 429/503 with `Retry-After` are routine, not exceptional.
3. **Supermarket ships files** — 50k+ SKU CSV exports; a single malformed row
   must not sink the batch, and memory must not scale with file size.

Core constraints: everything funnels through the
idempotent `enqueue_payload` seam (raw log truth, worker validates), no
second broker, and failures must be *countable* (exact DLQ accounting was an
explicit done-when criterion).

## Alternatives considered & trade-offs

| Decision point | Options | Why the winner won |
|---|---|---|
| Webhook auth | HMAC-SHA256 over body (chosen) · mTLS · JWT/OAuth | Shared-secret HMAC is one header, verifiable pre-parse, no cert/token lifecycle; mTLS is stronger but ops-heavy for partner onboarding; JWT adds expiry/key-rotation machinery we don't need at this scale |
| Timestamp protection | Signed body + separate ±300s window check (chosen) · sign `timestamp.body` · nonce cache | Window check kills delayed replays; a nonce cache needs state per request for marginal gain. **Known gap:** the timestamp header itself is not covered by the MAC — on-path attackers can shift it; TLS is the assumed transport, and signing `timestamp.body` is the documented upgrade path if partner threat models demand it |
| 202 semantics | Persist + return immediately (chosen) · validate inline then 200 · 202 then validate later | Validation latency stays off the partner's critical path; a fast 202 with `duplicate` flag lets partners self-dedupe; inline validation would make contract fixes block on partner retries |
| Rate limiting | Adaptive token bucket (chosen) · fixed RPS · leaky bucket | Partners degrade and recover; halve-on-429 / grow-on-success tracks that without config changes; injectable clock keeps tests deterministic (zero real sleeps) |
| Backoff machinery | tenacity + exception carrying the response (chosen) · hand-rolled loop · tenacity `wait_retry_after` | tenacity 9.x has **no** `wait_retry_after` — its `wait_exception(predicate)` is the supported path: raising `RetryableHttpStatusError(response)` lets the wait read `Retry-After` (delta-seconds or HTTP-date) while non-retryable errors pass through untouched; a hand-rolled loop reimplements stop/reraise semantics for nothing |
| CSV memory model | Generator chunks of 500 (chosen) · load whole file · line-by-line inserts | Chunking bounds memory at O(chunk) *and* amortizes DB round trips (one multi-row transaction per chunk); row-by-row inserts made 50k rows I/O-bound (~minutes), whole-file loading violates the benchmark |
| Malformed CSV rows | Inline classify → `dlq_records` in the chunk txn (chosen) · let the worker DLQ them | Exact DLQ counts are available the moment the file finishes, without a 50k-job worker run; the worker later re-validates idempotently (`UNIQUE(payload_id, error_type)`), so both paths converge on identical state |
| Bulk enqueue | `jsonb_to_recordset` single INSERT (chosen) · `executemany` · per-row `enqueue_payload` | O(1) round trips per chunk with the *same* ON CONFLICT semantics; verified in-batch duplicates skip correctly; per-row path kept for webhooks (one event per request) |

## Decision

- `BasePartnerAdapter` (pool, merchant, vertical, `transport` →
  `ingestion_runs.source`) with `IngestReport(accepted, duplicates, rejected,
  dlq)` — one count shape across transports.
- **Webhook:** `POST /webhooks/{merchant_id}` — `X-Signature` (HMAC-SHA256,
  constant-time), `X-Timestamp` window (returns the event time, doubling as
  the watermark), JSON-object check, merchant existence, then one
  transactional enqueue → **202** with `duplicate` flag; validation is the
  worker's job.
- **Poller:** per page — token-bucket acquire → GET → tenacity retry
  (`retry_if_exception_type`, `wait_exception(retry_after_seconds)`,
  `reraise=True`); 429/503 penalizes the bucket, 2xx rewards it; empty page
  ends pagination; items content-hash deduped.
- **CSV:** `iter_row_chunks` generator (500-row default) → validate each row
  against the current contract → batch enqueue → inline `insert_dlq` for bad
  rows; one bad row never aborts the file.

## Consequences, failure modes & second-order impacts

- **Clock discipline is now a partner dependency:** webhook watermarks come
  from partner-supplied timestamps — a skewed partner clock shifts watermarks
  (same class of risk as My Planning 007, now with a bounded window: ±300 s).
- **Adaptive limiting can over-shrink:** repeated penalties floor the rate at
  1/16 baseline; recovery is automatic on success but a flapping partner
  oscillates — observable via limiter state if polls feel slow.
- **Retry storms are structurally bounded:** bucket (pre-request) +
  Retry-After (post-429) compose; both waits are recorded in tests, so a
  regression in either is a test failure, not an incident.
- **Content-hash keys change re-upload semantics:** an unchanged re-upload is
  dropped (no watermark churn — good); a *changed* row is a new event (good);
  partners cannot force reprocessing of identical bytes (acceptable — there is
  nothing to reprocess).
- **Inline DLQ means two writers to `dlq_records`** (ingestor + worker);
  idempotency is the `UNIQUE(payload_id, error_type)` constraint from the queue design
  — the invariant, not the callers, keeps counts exact.
- The receiver is generic (any registered merchant), though the roadmap uses
  it for pharmacy; vertical enforcement lives in merchant registration, not
  the route.
