# My Planning 003 — `extra="allow"`: preserve unknown partner fields

## Context & problem statement

Partners always send more than our canonical model knows: `cold_chain_required`,
`prep_lead_time_mins`, `aisle`, promotional flags. The schema-gap profiler exists
precisely to *observe* these unmapped fields and propose canonical additions. If
validation drops them, the profiler has nothing to profile and the RFC loop starves.

Constraints: unknown fields must survive validation *and* version upcasts, must not
silently influence domain behavior, and must not break ingestion when a partner adds a
field overnight (reinforcing-loop dampening: no retry storm because of a new key).

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| `extra="forbid"` | Strictest; schema drift fails fast | Partner-side addition → whole batch rejected → outage-shaped blast radius for a *cosmetic* difference |
| `extra="ignore"` | Clean canonical objects | Data destroyed at the boundary; the profiler can never run on validated models |
| **`extra="allow"`** (chosen) | Profiler gets real data; forward-compatible ingestion; raw→canonical lossless for unknown keys | Model carries non-schema baggage; risk of extras shadowing real fields; PII could hide in extras |

## Decision

The shared `CanonicalModel` base sets `model_config = ConfigDict(extra="allow", frozen=True,
str_strip_whitespace=True)`. Extras ride along through `model_dump()` and are re-applied
explicitly by upcasters. Extras are **observability data only** — no validator reads them.

## Consequences, failure modes & second-order impacts

- **Shadowing:** an extra key that collides with a future canonical field name would be
  *overwritten* by the explicit constructor argument during upcast; the value still exists
  in the immutable `raw_payloads` row, so nothing is lost systemically — documented here so
  the behavior is a decision, not a surprise.
- **PII exposure:** extras are unbounded partner input. The profiler must sanitize/limit
  `sample_values` before persisting (the profiler's responsibility); metrics must never label by
  raw extra content.
- **Memory:** a pathological partner could send kilobyte-sized extras per row on a 50k-row
  CSV. Mitigation lives at the transport layer (raw payload size caps), not in contracts.
- Frozen models mean extras can't be mutated post-validation — mutation attempts raise,
  keeping the "contracts are values" invariant.
