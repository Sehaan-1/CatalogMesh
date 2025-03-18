# My Planning 011 — DLQ replay, observability, and the chaos suite

## Context

The ingestion platform handles the data path; the operations layer answers the on-call questions:
*the partner fixed their feed (or we fixed our adapter) — how do we reprocess
what we already accepted?* and *how do we see the system breathing, and prove it
survives the failure modes we get paged for?* Four decisions matter here.

## Decision 1 — replay synchronously from the raw log, never re-enqueue

`catalogmesh dlq replay --run-id Z [--dry-run]` re-validates each open DLQ
record **in-process, directly against `raw_payloads`**: upcast to the latest
contract, validate, watermark-apply, stamp `replayed_at` — all inside one
transaction per payload.

- **Why not re-enqueue jobs?** A replayed payload is a *point fix*, not new
  partner traffic. Re-enqueueing would re-enter the queue with a new job id,
  blur retry accounting, and depend on a worker being alive — all so we could
  reuse machinery that adds nothing. The raw log is already the recovery point
  (My Planning 006); replay reads it and writes canonical directly.
- **Why synchronous?** The operator asked a question and wants an answer in
  the same command: which payloads recovered, which are `still_invalid`, which
  were `stale`. A synchronous report is the product; a background job would
  just move the waiting elsewhere.
- **Why stamp `replayed_at` only on success?** Still-invalid and stale
  payloads must remain *open* for the next attempt — the whole point is that
  the next adapter fix can run the same command again (idempotent: a second
  replay finds zero open candidates).
- **Dry-run** plans the identical candidate set with zero writes, so on-call
  can preview blast radius before touching anything.

## Decision 2 — hand-rolled Prometheus registry, not prometheus_client / OTel

`catalogmesh/metrics.py` is ~150 lines: Counter, Gauge, Histogram, a registry,
Prometheus text rendering. The four platform instruments (`ingestion_lag_seconds`,
`dlq_rate_by_error_type`, `circuit_breaker_trips_total`,
`catalog_freshness_p95_seconds`) are exposed at `GET /metrics`.

- **Why not `prometheus_client`?** It adds a dependency, a multiprocess mode
  we do not need, and a global default registry we would still wrap for tests.
  The exposition format is a stable, trivial text spec; our tests can assert
  byte-exact output, which a third-party renderer makes fragile.
- **Why not the OpenTelemetry SDK?** OTel shines when you export to a
  collector backend. The spec asks for Prometheus scrape semantics; bolting
  OTel on would mean an exporter, a reader, and a conversion layer to produce
  the same `/metrics` text. The call sites are instrument-agnostic
  (`.inc() / .observe() / .set()`), so swapping in OTel or
  `prometheus_client` later is a one-module change.
- **Trade-off accepted:** single-process semantics (fine — asyncio is
  single-threaded; multi-process deployments swap the module, not the hooks).

## Decision 3 — freshness p95 computed in SQL at scrape time

`catalog_freshness_p95_seconds` is a gauge set during `/metrics` handling via
`percentile_cont(0.95) WITHIN GROUP (ORDER BY age)` over `canonical_items`.

- Maintaining a running p95 in the worker would need a histogram of row ages
  re-computed on every write — write-path cost for a number nobody reads
  between scrapes.
- SQL reads the truth: ages are derived from `updated_at`, which only the
  apply path touches. Scrape-time computation is O(n log n) on a table whose
  whole purpose is to be small enough to serve.
- `freshness-check` and `/health/merchants` use `min(updated_at)` per merchant
  (oldest row, not newest): freshness is a guarantee about the *whole*
  catalog — one stale item out of thousands must flag the merchant.

## Decision 4 — in-process chaos suite, not external fault-injection tools

`tests/test_chaos.py` runs five scenarios inside pytest: a 429 storm against
the poller (MockTransport), a truncated 50k feed into the blast-radius gate,
concurrent out-of-order webhook delivery (ASGITransport + `asyncio.gather`),
an invalid-HMAC flood, and the full DLQ → fix → replay recovery loop.

- **Why not Toxiproxy / chaos-mesh / k6?** Those tools inject faults at the
  network layer, which requires running infrastructure the CI sandbox does not
  have — and the failure modes that matter to this platform (429 policies,
  truncation, event ordering, signature validation) are all *protocol* faults
  we can inject precisely at the transport seam with `httpx.MockTransport`.
- **Why assertions must be order-independent:** the out-of-order race test
  cannot control which job claims first; it asserts the *invariant* (final
  price equals the newest event, at most one stale audit) under either order.
  An assertion that depends on the race resolving a particular way is a flake
  generator.
- The chaos suite is part of `pytest`, so "unit + integration + chaos" is one
  gate command — a failure can never be skipped by forgetting a second runner.

## Decision 5 — the demo resets its schema by default

`python -m catalogmesh.demo` (and `docker compose up`) drops and re-migrates
the demo schema on every start so the printed report is deterministic and a
restart never trips the deactivation gate against its own previous run.
`--keep-data` preserves state for iterative poking. A demo whose output
depends on leftover state is a demo you cannot trust.

## Consequences

- `/metrics` is dependency-free and byte-testable; hook calls are three lines
  each at the DLQ writer, the gate, and the worker.
- Replay adds no queue traffic and is safely re-runnable.
- The chaos suite shares the fixture database and the single gate command.
- The demo is the integration smoke test: three verticals, real transports,
  one report.
