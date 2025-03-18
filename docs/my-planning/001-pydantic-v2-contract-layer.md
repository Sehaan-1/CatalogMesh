# My Planning 001 — Pydantic v2 as the canonical contract layer

## Context & problem statement

CatalogMesh ingests partner payloads from three verticals (restaurant, supermarket,
pharmacy) over three transports (HMAC webhook, paginated REST, streaming CSV). Every
downstream stage — raw payload log, worker validation, shadow diff, profiler — must agree
on one canonical representation of an item. Constraints:

- Validation must run at every system boundary (network payloads, file rows, replayed
  DLQ records) with clear, machine-readable error contexts.
- The models are on the hot path of a 50k-row CSV stream, so per-record overhead matters.
- `mypy --strict` is non-negotiable; the team wants one toolchain, not five.
- Contracts must carry JSON Schema for documentation and future partner-facing tooling.

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| **Pydantic v2** (chosen) | Rust-core validation (fast), first-class `Decimal`/`date` support, JSON Schema export, `extra` handling built in, ubiquitous | Runtime dependency with native wheel; coercion rules can surprise (lax by default) |
| msgspec | Fastest decode; good typing | Weaker cross-field validator ergonomics; smaller ecosystem for structured errors; JSON Schema support immature |
| attrs/dataclasses + hand validation | Zero deps, total control | Re-implements error accumulation, coercion, schema export — foundational utility reinvention |
| JSON Schema (jsonschema lib) | Schema is the source of truth | No Python type checking, poor `mypy` integration, awkward for nested cross-field invariants |
| marshmallow | Mature serialization | Serialization-focused; typing story is legacy |

Latency vs. simplicity: msgspec would shave decode time, but validation here is dominated
by domain checks (GTIN checksums, select-window invariants), not by parsing, so the
difference is second-order. Pydantic's structured `ValidationError` is worth more than the
microbenchmark.

## Decision

Use **Pydantic v2** (`pydantic>=2.7,<3`) for all canonical contracts, with:

- a shared `CanonicalModel` base (see My Planning 003),
- domain validators written as field/model validators (never coercion-only),
- lint/type/test gates: `ruff check`, `ruff format --check`, `mypy --strict`, `pytest`.

## Consequences, failure modes & second-order impacts

- **Coercion surface:** lax mode accepts `"8.99"` and `8.99` for `Decimal` — desirable at
  the wire boundary, but means *stringly-typed* bugs (e.g. `"8,99"`) surface as
  `ValidationError`, which the worker must map to `SCHEMA_MISMATCH` rather than crash on.
- **Version pin:** `<3` bound means a future Pydantic major is a deliberate migration,
  not a surprise.
- Every downstream component (worker, guard, profiler) imports these models; changing a
  validator crosses component boundaries and must be gated by the contract test suite.
- JSON Schema export becomes a partner-facing artifact later — field renames are now API
  changes.
