# My Planning 004 — Decimal money, check-digit GTIN, strict boundary validation

## Context & problem statement

Money and identifiers are where catalog systems quietly corrupt data:

- float arithmetic → `0.1 + 0.2 != 0.3`; price drift compounds across 50k SKUs and the
  blast-radius guard would fire on rounding artifacts instead of real spikes,
- GTIN/EAN-13 with a wrong check digit poisons downstream price lookups and partner
  reconciliation,
- negative prices or stock arrive from decimal-shift bugs *at the partner* — the exact
  failure the guard must catch later, so the boundary must already reject them.

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| `float` for money | Native JSON number | Binary rounding; unacceptable for financial state |
| Integer minor units (cents) | Exact | JSON payloads arrive as `"8.99"`/`8.99`; every boundary needs conversion; per-kg prices need >2 dp anyway |
| **`Decimal` + validators** (chosen) | Exact, matches wire format, `ge=0` + 4-dp cap express policy directly | Slightly slower than float (irrelevant at our volumes); JSON Schema renders as `number` |
| GTIN as `int` | Natural | Loses leading zeros (`036000291452`), JSON round-trip hazards |
| GTIN as plain `str` (no check) | Zero cost | Wrong-check-digit rows pass validation and fail *after* publish — downstream of the guard |
| **GTIN as check-digit-validated `str`** (chosen) | Rejects corruption at the boundary; keeps leading zeros | Algorithm must be correct — pinned by tests against known-valid retail codes |

## Decision

- `Money` = `Decimal`, finite, `>= 0`, at most 4 decimal places (per-kg bulk prices).
- `PriceDelta` = finite `Decimal` with the same precision cap (modifier deltas *may* be
  negative).
- `Gtin` = string of length 8/12/13/14 passing the GTIN mod-10 check digit
  (rightmost data digit × 3, alternating); leading zeros preserved.
- Batch expiry: `expiry_date > manufactured_on` when both present; uniqueness of
  `batch_number` within an item; `quantity >= 0`.
- Dosage, meal periods, controlled schedules: pattern/enum-validated at v1 so v2
  structuring upcasts are total (see My Planning 002).

## Consequences, failure modes & second-order impacts

- `ValidationError` on a whole CSV *row* → row goes to `dlq_records` with
  `INVALID_PRICE` / `MISSING_GTIN` typing (the shared failure taxonomy) — never abort the batch.
- 4-dp cap is a policy: a partner sending 5-dp per-kg prices gets rejected; changing the
  cap is a contract change with test updates, not a hotfix.
- Check-digit rejection shifts some failures *earlier* than partners expect; partner
  onboarding docs must state the rule to avoid support noise.
- Rejecting negatives at the boundary means the guard's `zero_price_pct` metric in
  The guard measures *missing* prices, not sign errors — signs can't reach it anymore.
