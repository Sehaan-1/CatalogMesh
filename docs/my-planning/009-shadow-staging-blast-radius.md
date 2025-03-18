# My Planning 009 — Shadow staging, pre-commit diff, and the blast-radius breaker

## Context & problem statement

Reliable ingestion also made *bad* ingestion reliable: a
truncated partner CSV would faithfully wipe 40% of a merchant's catalog, and a
decimal-shift bug would faithfully publish 10× prices — the watermark guard
(W007) only orders events, it cannot judge whether the new state is
*plausible*. Publishing is the one step where a partner's mistake becomes our
incident, because the merchant's live catalog is customer-facing.

Requirements: detect implausible bulk changes **before** they touch live
state, give on-call a human gate with exactly two exits (publish what was
staged, or discard it), and keep the whole decision auditable as structured
data.

## Alternatives considered & trade-offs

| Option | Pros | Cons |
|---|---|---|
| **Shadow table + pre-commit diff** (chosen) | Live is never in an inconsistent state — the dangerous bytes land in a table nobody reads; diff is one SQL statement against two tables; approval publishes exactly what was reviewed | Extra table + one copy step per sync; shadow rows must be cleaned up (done on commit/rollback) |
| Write-through, then detect & repair | No staging cost | Live *was* wrong for the window between apply and alert; repair requires inverse diffs — a second bug class |
| Diff-only (compute metrics, publish anyway unless blocked) | No shadow | Cannot block "before touching live" — the done-when criterion forbids it |
| Snapshot `canonical_items` per run (copy-on-write of live) | Diff is shadow-vs-shadow | Copying a full catalog per sync is O(catalog) writes for O(delta) information |
| Global thresholds | One config | One trigger-happy merchant's stricter needs shouldn't gate every merchant; per-merchant rows keep defaults sane |
| Block + email only (no CLI) | Simpler | The gate would need a console anyway; approve/rollback are the smallest possible state machine |

## Decision

- **Staging:** the worker routes validated items by run source — `poll`/`csv`
  runs stage into `shadow_items(run_id, merchant_id, item_key, …)` (PK is
  run-scoped); webhook events keep the direct watermark-guarded path (single
  events have no wipeout shape). Staging is last-write-wins in job order; the
  watermark comparison happens once, at publish, against live.
- **Diff (one SQL statement):** `added_count` (shadow∖live),
  `modified_count` (content `IS DISTINCT FROM`), `deactivated_count`
  (live∖shadow), `zero_price_pct` (shadow items whose price field — `price` /
  `unit_price` / `price_per_kg` across verticals — casts to numeric 0),
  `max_price_ratio` (max new/old over modified pairs with old > 0).
- **Policy:** `blast_radius_policies` per merchant, defaults 25% deactivated /
  5% zero-price / 3.0× ratio; strictly-greater comparison (exactly 25% passes).
- **Gate:** `finalize_run` (only `poll`/`csv` runs, only when every job is
  terminal) runs in one transaction: within policy → commit shadow to live
  (watermark-guarded INSERT…ON CONFLICT) + run `completed`; tripped → run
  `blocked_pending_approval` + structured alert
  (`event/tripped/diff/policy/action_required`, also logged as JSON) and the
  shadow **stays** — it is the artifact approval would publish.
- **Human gate:** `catalogmesh approve|rollback --run-id` — each a single
  transaction that locks the run row (`FOR UPDATE`), so concurrent or repeated
  transitions serialize and fail cleanly from wrong states.

## Consequences, failure modes & second-order impacts

- **Full-snapshot assumption:** deactivated% only means "wipeout" if the sync
  intended to carry the whole catalog. A deliberately partial feed would trip
  the breaker every time — on-call relaxes that merchant's policy row rather
  than disabling the gate (that is what per-merchant policies are for).
- **Content-hash dedup interacts with staging:** a re-export of *identical*
  rows is a no-op, so its shadow can be empty and deactivated% reads 100% —
  conservative (blocks), never permissive. Tests build "second syncs" with
  moved stock precisely because this behavior is real.
- **DLQ'd rows count as deactivated** — correctly: they never staged, so the
  proposed catalog really would drop them. A dirty partner file therefore
  surfaces as policy pressure, with `dlq_records` as the forensic detail.
- **Blocked runs hold shadow rows** (disk grows until an on-call decides) —
  bounded by one shadow per blocked run; alerts carry the run id so nothing
  is silently forgotten.
- **Old→new price intros (0 → >0)** are not ratio-comparable and are not
  spike-tripped; they remain visible via `modified_count` in the alert.
  Documented gap, revisit if seen in the wild.
- **Run states now carry meaning** (`approved` vs `completed` vs
  `rolled_back`), so observability can distinguish human publishes from
  automatic ones — the metrics endpoint reads this directly.
