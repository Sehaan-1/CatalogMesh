# CatalogMesh

[![CI](https://github.com/Sehaan-1/CatalogMesh/actions/workflows/ci.yml/badge.svg)](https://github.com/Sehaan-1/CatalogMesh/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![ruff](https://img.shields.io/badge/ruff-checked-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)
[![mypy strict](https://img.shields.io/badge/mypy-strict-2A6DB2)](https://mypy-lang.org/)
[![tests](https://img.shields.io/badge/tests-187%20passed-brightgreen?logo=pytest&logoColor=white)](https://github.com/Sehaan-1/CatalogMesh/actions/workflows/ci.yml)

Multi-vertical catalog ingestion — restaurant (POS), supermarket (CSV),
pharmacy (webhook) — with versioned canonical contracts, an immutable raw
payload log, shadow-mode publish guards, typed DLQ with on-call replay, and
Prometheus-style observability.

```bash
docker compose up --build   # Postgres + end-to-end demo on :8000
```

The demo resets its schema, runs all three verticals through real transports
(signed webhook POST, REST poll, CSV), prints a freshness report, then serves
`/metrics`, `/health/merchants`, and `/webhooks/{merchant}`. A caller that
received `202` with a `payload_id` can poll `GET /webhooks/payloads/{payload_id}`
(shared secret via `Authorization: Bearer …`, `X-Api-Key`, or HMAC
`X-Signature`/`X-Timestamp`) to learn whether the job is `pending`,
`processed`, or in the DLQ — the raw payload is never returned unless
`?include_payload=true` is explicitly requested.

## Demo

<p align="center">
  <img src="docs/catalogmesh-operations.gif" alt="CatalogMesh operations walkthrough: connect, ingest, stage, publish, and replay" width="960">
</p>

A two-minute run through the full operations flow — connect, ingest, validate,
stage, publish, and replay — recorded against the local stack.

## Architecture

```text
  restaurant POS ─── HTTP poll ────┐   ingestion transports
  partner systems ── HMAC webhook ─┤   (token bucket + Retry-After,
  supermarket CSV ── streaming ────┘    replay window, chunked parsing)
               │
               ▼
  ┌───────────────────────────────────────────┐
  │  raw_payloads — append-only, signed time, │  recovery point:
  │  idempotency_key (no-op duplicates)       │  everything replays from here
  └───────────────────┬───────────────────────┘
                      │  SKIP LOCKED worker: claim → upcast → validate
          ┌───────────┴───────────┐
          ▼                       ▼
   typed DLQ               bulk/poll stages into shadow_items
   SCHEMA_MISMATCH /        │  pre-commit diff vs live
   STALE_EVENT /            │  blast-radius policy (deactivated_pct,
   INVALID_PRICE /          │  zero_price_pct, max_price_ratio)
   MISSING_GTIN             ▼
          │          BLOCKED_PENDING_APPROVAL ── catalogmesh approve|rollback
          │                │ approved
          │                ▼
          │         canonical_items ◀── webhook events apply directly,
          │                │             guarded by source watermark
          ▼                │
   catalogmesh dlq replay ─┘   sync reprocess from raw_payloads
                               (no partner re-send, no job re-enqueue)

   observability:  GET /metrics            four instruments, Prometheus text
                   GET /health/merchants   per-merchant age / queue / DLQ
                   catalogmesh freshness-check   exit 1 when any merchant stale
```

## What's inside

| Area | Scope |
|------|-------|
| Contracts | Versioned contracts & vertical validation |
| Queue | Immutable raw log, watermarking, SKIP LOCKED worker |
| Transports | Webhook / REST poller / streaming CSV |
| Safety | Shadow-mode diff & blast-radius circuit breaker |
| Profiler | Schema-gap profiler & RFC generator |
| Operations | DLQ replay CLI, observability, chaos suite |

Partners can pre-check a feed with `catalogmesh csv validate --file feed.csv`
(offline: streams the file, reports 1-based row numbers and error types,
writes nothing to the database, exit 1 when any row is invalid) — fix
malformed rows there instead of creating an ingestion run and DLQ records,
then ingest the clean file. Supports `--vertical`, `--contract-version`,
and `--format json`.

On-call tooling includes `catalogmesh runs list|inspect` (the blocked-run inbox:
merchant, staged/live counts, thresholds, and the exact tripped rules from the
pre-approval diff), `catalogmesh dlq list|replay` (triage + synchronous reprocessing
from the raw log, `--dry-run` supported), `catalogmesh freshness-check`
(cron exit code), `catalogmesh policy show|set` (per-merchant blast-radius
thresholds, see below), `GET /metrics` + `GET /health/merchants`
(`ingestion_lag_seconds`, `dlq_rate_by_error_type`,
`circuit_breaker_trips_total`, `catalog_freshness_p95_seconds`), a chaos
suite (429 storms, truncated 50k feeds, out-of-order races, HMAC floods,
e2e replay recovery), and the one-command three-vertical demo.

Operators can tune a merchant's blast-radius thresholds without SQL:

```console
catalogmesh policy show --merchant m-super            # effective values (defaults if unconfigured)
catalogmesh policy set  --merchant m-super --max-deactivated-pct 10 --max-price-ratio 2.5
```

`policy set` changes only the flags given (the rest keep their current values)
and prints the effective policy; `--format json` is supported on both commands.
Ranges are validated before any write: the two percentages must be within
0–100 and `--max-price-ratio` at least 1 (exit 2 on a bad value, exit 1 for an
unknown merchant or a `set` with no threshold flags).

## Benchmarks

Measured with [`scripts/benchmark.py`](scripts/benchmark.py) in the CI
sandbox (Python 3.11, Postgres 16 via `pgserver`, single worker, warm pool):

| Workload | Result |
|---|---|
| Worker throughput (validated payloads → applied) | **~906 payloads/s** (500 in 0.55 s) |
| Webhook accept latency (ASGI, n = 50) | p50 **1.9 ms**, p95 2.1 ms |
| CSV 5,000-row sync end-to-end (ingest + worker + finalize) | 5.78 s → **~865 rows/s** |
| `/metrics` scrape (n = 50) | p50 **2.9 ms**, p95 3.3 ms |
| 50,000-row live catalog seed (set-based SQL) | **0.62 s** |

Reproduce: `PYTHONPATH=src .venv/bin/python scripts/benchmark.py`
(boots a throwaway Postgres; touches no local data).

## Layout

```text
src/catalogmesh/
  contracts/            # versioned Pydantic models, upcasters, item_key seam
  db/                   # migrations 0001..0003, pool (JSONB), repo (queue/UPSERT/DLQ)
  worker/               # claim → upcast → validate → apply → finish
  transports/           # HMAC webhook, REST poller (token bucket), streaming CSV
  guard.py              # shadow diff, blast-radius policy, approve/rollback
  profiler.py           # model_extra capture → schema_gap_profiles
  schema_report.py      # ranked Schema Evolution Proposal (md/json)
  dlq.py                # dlq list + synchronous replay from the raw log
  health.py             # per-merchant freshness (CLI + endpoint share one SQL)
  metrics.py            # hand-rolled Prometheus registry
  observability.py      # /metrics + /health/merchants app
  demo.py               # three-vertical end-to-end demo entrypoint
  cli.py                # runs|approve|rollback|schema-report|dlq|freshness-check|policy
scripts/benchmark.py    # the numbers quoted above
fixtures/               # multi-vertical partner payloads (valid + invalid)
tests/                  # contract matrix + Postgres integration + chaos (187)
docs/my-planning/      # my planning 001..011
Dockerfile              # demo image (python:3.11-slim)
docker-compose.yml      # Postgres 16 + demo service (:8000)
```

## Development

```bash
python -m venv .venv && .venv/bin/pip install -e ".[dev]"

.venv/bin/ruff check .            # lint
.venv/bin/ruff format .           # format
.venv/bin/mypy --strict           # type check (src/catalogmesh)
.venv/bin/pytest                  # 187 tests: unit + integration + chaos,
                                  # hermetic — pgserver boots PG 16

docker compose up --build         # end-to-end demo, report on stdout
```

## My planning

Context, alternatives, and rationale live in
[`docs/my-planning/`](docs/my-planning/):

- **001–004** — Pydantic v2 contracts: versioned models, upcasters,
  `extra="allow"` for partner fields, Decimal money + GTIN boundaries
- **005–007** — Postgres `SKIP LOCKED` queue, append-only raw log with
  `idempotency_key`, `source_updated_at` watermark guard
- **008–010** — HMAC webhooks / adaptive polling / streaming CSV, shadow
  staging + blast-radius breaker, schema-gap profiler
- **011** — synchronous DLQ replay, hand-rolled Prometheus registry,
  SQL p95, in-process chaos suite, self-resetting demo
