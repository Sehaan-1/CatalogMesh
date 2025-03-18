# My Planning 002 — Versioned models (v1/v2) with explicit upcasters

## Context & problem statement

Partner schemas evolve on their schedule, not ours. We need:

- old payloads (already immutable in `raw_payloads`) to remain validatable forever,
- a path to tighten/structure the canonical model without breaking in-flight data,
- DLQ replay from the raw log to work *after* an adapter fix, without asking partners
  to re-send.

The system must answer: given a payload tagged with its contract version, what is the
current canonical form, and can that conversion fail?

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| Single "latest" schema only | Simplest | Editing a field silently changes how *historical* payloads validate; replay semantics drift; no migration story |
| DB-row versioning (columns per version) | Persistent | Couples contract evolution to storage migrations; replay from raw log still needs a code-level converter |
| Store raw + reparse on read (no versioned models) | One parser | Parser must handle every historical shape forever inside one function; untestable branching; violates SRP |
| **Versioned models + explicit upcasters** (chosen) | Each version frozen and independently testable; conversions are pure, total functions; replay is deterministic | Some structural duplication across versions; every bump needs an upcaster |

Consistency vs. flexibility: upcasters favor *explicit* consistency — a v1→v2 conversion
either exists and is tested, or ingestion fails loudly. Latency cost is one extra object
construction per payload, negligible against I/O.

## Decision

- Each vertical ships `v1` and `v2` modules under `catalogmesh/contracts/<vertical>/`.
- `catalogmesh.contracts.upcasters` holds pure `v1 -> v2` functions and a registry
  (`get_model(vertical, version)`, `upcast_to_latest(vertical, payload, from_version)`).
- Conversion failures raise `UpcastError` (distinct from `ValidationError`) so the worker
  can classify them into the DLQ taxonomy (`SCHEMA_MISMATCH`).
- **Invariants of the v2 deltas:**
  - *Restaurant:* `meal_periods: list[str]` → `list[MealPeriod]` enum, plus derived
    `availability_windows` (canonical default times per period).
  - *Supermarket:* `unit_price` + `is_weighted` flag → mutually exclusive
    `unit_price` / `price_per_kg`.
  - *Pharmacy:* free-text `dosage: str` → structured `dosage {strength, unit}`;
    `controlled_schedule: str` → enum. Parsing is total because v1 already pattern-validates
    both fields.
- Unknown partner fields are carried across the upcast (My Planning 003).

## Consequences, failure modes & second-order impacts

- **Duplication is intentional:** v2 sub-models (modifier groups, batches) are copies, not
  imports of v1 — otherwise a v1 edit would silently mutate v2 behavior (coupling across
  version boundaries).
- A future v3 adds a registry entry + upcaster; nothing else changes. Missing upcaster →
  `UpcastError` at the boundary, not a wrong-shaped publish.
- Derived restaurant windows are *conservative defaults* (all days); merchants needing
  real schedules get them from a future partner feed — a known approximation, documented
  in the upcaster, not hidden in validation.
- The shadow-diff guard compares canonical shapes; version bumps that restructure
  fields must not change *semantic* values, or the diff would false-positive — hence the
  "upcast preserves meaning" test suite.
