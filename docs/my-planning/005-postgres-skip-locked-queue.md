# My Planning 005 — Postgres `FOR UPDATE SKIP LOCKED` queue + async worker

## Context & problem statement

Every ingested payload becomes a job that must be processed **at least once**,
by exactly one worker at a time, without losing jobs when a worker dies.
Constraints from the wider system:

- The platform already requires Postgres 16 as its single state store
  (raw log, canonical catalog, DLQ all live there).
- Operational budget is small: this is a data pipeline, not a fleet — adding
  brokers adds deploy surface, monitoring, and a second durability story.
- Enqueue happens on the webhook hot path: it must be one fast transaction
  that cannot lose the payload or the job derived from it.
- Guard approval, DLQ replay, and freshness checks all need to query
  job/payload state with SQL — state outside the DB would force cross-system
  joins.

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| **Postgres `SKIP LOCKED`** (chosen) | Zero new infrastructure; enqueue+job atomic in one transaction; job state queryable with the same SQL as everything else; claim is a single statement with well-understood semantics | Polling loop adds latency (mitigated: 10–50 ms poll); hot rows contend on one table (fine at our volumes); DB takes queue write load |
| RabbitMQ / Redis Streams / SQS | Purpose-built delivery, push not poll | Second system to operate, second durability/backup story, dual-write race (DB commit vs broker ack), joins across stores for guard/replay |
| `LISTEN/NOTIFY` on Postgres | No polling | Notify is fire-and-forget (lost on disconnect → still need polling fallback); payload must stay in table anyway |
| `SELECT FOR UPDATE` without `SKIP LOCKED` | — | Workers block each other on the head row: convoy effect, throughput collapses to serial |
| Async (asyncpg) vs threads | Matches roadmap's "async worker"; many connections cheap; I/O-bound workload | GIL irrelevant for I/O; slightly more ceremony in tests (asyncio) |

Latency vs. simplicity: a broker wins on raw claim latency, but every payload
already commits to Postgres first — the broker would only carry a pointer,
adding a dual-write failure mode (commit without enqueue, or vice versa) for
milliseconds we do not need at current volumes.

## Decision

- `ingestion_jobs` is the queue; claim is one atomic statement:
  `UPDATE ... WHERE job_id = (SELECT ... WHERE status='pending' ORDER BY job_id
  FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING ...`.
- Worker (`catalogmesh.worker.loop.run_worker`) polls with a short interval,
  processes on the same connection it claimed on, and marks
  `done` / `dlq` / `failed`.
- The worker is async (asyncpg), one connection per worker from a pool.
- Tests run against `pgserver`-bundled **PostgreSQL 16.2** — hermetic, no
  docker/service container in CI; `docker-compose.yml` still provides PG 16
  for the running platform.

## Consequences, failure modes & second-order impacts

- **At-least-once:** a worker dying between apply and `finish_job` leaves the
  job in `processing`. Recovery = requeue (manual for now; replay tooling covers the rest);
  reprocessing is idempotent thanks to the watermark guard (My Planning 007) —
  that pairing is why at-least-once is safe here.
- **Poison messages:** a payload that crashes the *handler* would loop forever
  if retried blindly; domain errors go straight to `dlq` (no retry), unexpected
  faults park the job as `failed` with `last_error` — visible, not spinning.
- **Polling cost:** idle workers poll every 50 ms — negligible for 1–2 workers;
  if worker counts grow, the poll interval and the partial pending index are
  the knobs (documented here so they are tuned, not guessed).
- **Table growth:** jobs accumulate; a future version may archive `done` rows. The
  partial index `WHERE status='pending'` keeps claims O(pending), not O(table).
- CI is now self-contained: no external services, one less flake source.
