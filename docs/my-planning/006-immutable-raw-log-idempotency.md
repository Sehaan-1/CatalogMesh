# My Planning 006 — Append-only raw payload log with `idempotency_key`

## Context & problem statement

Three failure modes must be impossible or harmless:

1. **Duplicate delivery** — webhooks redeliver, pollers re-fetch, CSVs get
   re-uploaded. Duplicates must be no-ops, not double publishes.
2. **Data loss after ingest** — once a payload is accepted (202), it must
   survive adapter bugs, bad deployments, and schema mismatches *forever*,
   because replay works from the raw log instead of asking partners to
   re-send.
3. **Silent mutation** — if code (or a human) could UPDATE a raw row, the
   audit trail and replay semantics would be lies.

Constraints: enqueue is on the webhook hot path (one transaction, non-blocking
to the partner), and the same payload must be re-processable any number of
times with identical results (idempotency).

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| Rely on job-level dedup only | Fewer tables | Raw payloads overwritten/lost → no replay, no forensics |
| Soft-delete / `deleted_at` on payloads | "Recoverable" | Mutable history; replay reads become archaeology |
| **Append-only table + DB trigger + unique `idempotency_key`** (chosen) | Enforced by the database, not by app discipline; dedup is an index; replay source is unambiguous | Table grows (partitioning/retention later); UPDATE/DELETE impossible even for GDPR-style needs — must be handled by partition drop or crypto-shred later |
| Store raw payloads in object storage (S3) | Cheap growth | Second store before we need it; transactional enqueue+job lost; replay path crosses systems |

Simplicity vs. flexibility: a trigger is blunt — it forbids *all* mutation —
but that bluntness is the point: immutability is an invariant the DB
guarantees even if application code has a bug.

## Decision

- `raw_payloads`: `payload JSONB`, `contract_version`, denormalized `vertical`
  (the event carries its own context for replay), `source_updated_at`
  (watermark input), `idempotency_key TEXT UNIQUE`.
- A `BEFORE UPDATE OR DELETE` trigger raises on any mutation — append-only is
  enforced server-side.
- `enqueue_payload` runs in one transaction: insert payload
  `ON CONFLICT (idempotency_key) DO NOTHING`; **only if a row was actually
  inserted** is an `ingestion_jobs` row created. Duplicate → existing
  `payload_id` returned with `created=False`, zero new jobs.
- Validation does **not** happen at enqueue: raw accepts anything (partner
  gets a fast 202); the worker validates and classifies failures into
  `dlq_records`.

## Consequences, failure modes & second-order impacts

- **PII/secrets sit in the raw log** (whatever partners send): retention and
  redaction policies are now a real obligation — noted for ops, enforced
  later by partition drops, never by in-place edits.
- **Storage growth** is linear in traffic; acceptable now, partitioning by
  `received_at` is the documented scaling path (not built prematurely).
- Concurrent duplicate enqueues race on the unique index — exactly one wins;
  the loser reads the winner's `payload_id`. No double jobs, by construction.
- Because job creation is conditional on payload creation, "duplicate payload"
  and "duplicate job" cannot diverge — one invariant covers both.
- Replay reads only this table: an adapter fix reprocesses history
  without partner cooperation, and every replay is provably against the
  bytes that originally arrived.
