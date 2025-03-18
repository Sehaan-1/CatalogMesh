# My Planning 010 — Schema-gap profiler & Schema Evolution Proposal

## Context & problem statement

The contracts made partners free to send extra fields (`extra="allow"` was a
deliberate choice — W003) — which created a blind spot: nobody knows *which*
unmapped attributes partners actually send, how often, or whether four
independent partners agree on one. Without that evidence, adding a canonical
field is a guess; with it, a schema-evolution RFC writes itself.

Requirements: capture `model_extra` from every ingested payload into a
`schema_gap_profiles` table `(vertical, field_path, inferred_types, null_rate,
cardinality, merchant_count, sample_values)`, expose
`catalogmesh schema-report --vertical <name>` as a ranked Markdown/JSON
proposal, and do it **without slowing ingestion**, with **deterministic**
rankings.

## Alternatives considered & trade-offs

| Decision point | Options | Why the winner won |
|---|---|---|
| Capture point | Worker, after successful validation (chosen) · transport-side ingest hooks · report-time scan of `raw_payloads` | One hook covers all three transports (every payload becomes a job); post-upcast `model_extra` measures gaps against the **latest** contract (the thing we'd extend), not a historical version; report-time scans would make the report O(payloads) every run and leave the required table unpopulated |
| Concurrency | Per-field `INSERT … FOR UPDATE` combine in one transaction (chosen) · last-write-wins UPDATE · SQL-only array combine | Read-combine-write under a row lock cannot lose counts between parallel workers; last-write-wins silently drops observations; the capped-set combine in pure SQL was unreadable and untestable — the Python-side combine is both |
| Performance shape | O(extras) statements per payload, zero cost without extras (chosen) · recompute all profiles nightly | Meets "without slowing ingestion" literally: payloads with no extras do no profiler work at all; a 400-payload timing test with a generous CI budget guards against scan-per-payload regressions |
| Cardinality | Capped distinct set + `cardinality_capped` flag (chosen) · exact forever · sketches (HLL) | Exact incremental cardinality needs the full value set (unbounded); a cap of 100 keeps enum-shaped fields — the interesting ones for evolution — exact, and reports ID-shaped fields honestly as "100+"; HLL is infrastructure we don't need at this scale |
| Sample distinctness | By JSON representation (chosen) · Python set equality | Python `True == 1` would silently conflate two distinct JSON values, and dict samples are unhashable — JSON-text keys fix both and match how JSONB itself distinguishes values |
| Ranking | `merchant_count` desc, then `occurrence_count` desc, then name (chosen) · frequency only · manual curation | "Four independent partners send this" beats "one partner sends it a lot" for RFC credibility; the name tiebreak makes the order a total order — byte-identical Markdown/JSON across runs |
| Null semantics | Present-but-null counts to `null_count`; absent is not an occurrence (chosen) · treat absent as null | A field a partner never sends is a different signal (not adopted yet) than one sent as `null` (adopted, unset); conflating them would poison `null_rate` |
| DLQ'd payloads | Not profiled (chosen) · profile raw keys anyway | No model ⇒ no `model_extra`; a payload that fails validation tells us about *contract violations*, which `dlq_records` already owns |

## Decision

- Migration 0003: `schema_gap_profiles(vertical, field_path, …)` with
  `occurrence_count`, `null_count`, `inferred_types[]`, `merchant_ids[]`
  (`merchant_count = len`), capped sorted `sample_values` JSONB,
  `cardinality` + `cardinality_capped`, first/last seen timestamps.
- `profiler.record_extra_profile` runs from the worker after validation:
  sorted-key lock order (deadlock-safe), one transaction per payload's extras.
- `schema_report.build_schema_evolution_proposal` loads one vertical, ranks
  with the total order, and renders Markdown (table, first 5 samples, fixed
  `%.2f%%` null rates) or JSON (`sort_keys`, indented) — both deterministic.
- CLI: `catalogmesh schema-report --vertical <v> [--format md|json]`, exit 2
  on unknown vertical (argparse choices).

## Consequences, failure modes & second-order impacts

- **Profiles are cumulative** across runs and never decayed — a field a
  partner stopped sending months ago still ranks high. Acceptable now (the
  table is small, one row per field); a decay/last-seen-window policy is the
  documented next step if stale fields start crowding proposals.
- **Post-upcast view** means a field mapped in v2 but sent by v1-only
  partners shows no gap (correct — it *is* mapped), while genuinely new
  attributes accumulate with exact counts.
- **Capped cardinality** makes "100+" ambiguous between99+ and 9,000 — the
  flag, not the number, is the signal; RFC authors wanting exact numbers can
  query `raw_payloads` directly.
- **null_rate > 0 on a top candidate** is itself an RFC argument (partners
  disagree on whether the field is required) — surfaced, not hidden.
- Determinism is a test contract: changing the rank order, sample ordering,
  or Markdown layout breaks byte-equality tests on purpose.
