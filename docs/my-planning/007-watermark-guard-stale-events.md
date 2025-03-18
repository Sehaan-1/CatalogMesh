# My Planning 007 — `source_updated_at` watermark guard, stale events dropped in SQL

## Context & problem statement

Webhooks arrive out of order: a price update for 10:00 can land after the
10:05 update it precedes. If the worker applied payloads in arrival order, live
catalog state would **regress** — older prices/stock would overwrite newer
ones, the merchant catalog would flicker, and the blast-radius guard
would fire on phantom diffs.

The guard must therefore answer, atomically: *"is this event older than what
we already published?"* — and it must do so under concurrency (multiple
workers, same item from different merchants' feeds), without a read-then-write
race.

Also required by the taxonomy: stale events are recorded (`STALE_EVENT`) so
they are observable (metric, `dlq list`), not silently vanish.

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| Read live row, compare in Python, write if newer | Obvious | Two round-trips; TOCTOU race between read and write; needs app-level locking |
| `SELECT ... FOR UPDATE` then compare | Correct | Extra round-trip + lock hold time; same result as doing it in SQL |
| **Single `INSERT ... ON CONFLICT DO UPDATE ... WHERE EXCLUDED.ts >= live.ts`** (chosen) | Atomic compare-and-set; one statement; Postgres takes the row lock only for the conflict path; naturally idempotent on replay | Semantics live in SQL — must be tested (and are: out-of-order, equal-ts, concurrent tests) |
| Logical replication / versioned rows (keep every version, latest = max) | Full history in canonical_items | Duplicates raw_payloads' job; storage + query cost; history already exists in the raw log |

Consistency vs. latency: the SQL guard gives us linearizable per-item
updates for the cost of one statement — strictly better than any app-side
sequence.

## Decision

- Every payload carries `source_updated_at` (partner/business event time, not
  arrival time) — stored on `raw_payloads`, used as the watermark.
- Apply = one statement:

  ```sql
  INSERT INTO canonical_items (...) VALUES (...)
  ON CONFLICT (merchant_id, item_key) DO UPDATE
     SET item = EXCLUDED.item, source_updated_at = EXCLUDED.source_updated_at, ...
  WHERE EXCLUDED.source_updated_at >= canonical_items.source_updated_at
  RETURNING merchant_id
  ```

- **No row returned ⇒ the event was stale** ⇒ worker records a `STALE_EVENT`
  dlq row (auditable, countable) and finishes the job `done` — a stale event
  is a *clean drop*, not a failure: retrying it can never succeed, so it must
  not occupy retry paths.
- `>=` (not `>`): equal timestamps re-apply the same data — required for
  idempotent at-least-once reprocessing after a crash (My Planning 005).

## Consequences, failure modes & second-order impacts

- **Partner clock skew** is now a real risk class: a partner whose clock runs
  slow will have legitimately-newer events dropped as "stale". Mitigation is
  observability, not logic: `STALE_EVENT` rate per merchant is an observability
  metric and a health signal — documented here so it is monitored, not
  discovered in an incident.
- Timestamps must be timezone-aware everywhere; naive datetimes are rejected
  at the driver — an explicit boundary rule.
- The guard covers the watermark only; it does not validate the payload
  itself (worker validation does) — separation of concerns keeps the SQL
  statement trivial to reason about.
- The shadow diff compares pre/post canonical state; because the guard
  prevents regressions, any *detected* shrinkage is a genuine partner-side
  wipeout, not an ordering artifact.
- Equal-timestamp overwrite means two *different* payloads with the same
  `source_updated_at` resolve to last-writer-wins; partners must send a
  monotonically non-decreasing timestamp per item — stated in onboarding docs.
