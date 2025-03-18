-- Schema-gap profiles — one row per (vertical, unmapped field).

-- Written incrementally by the worker from validated models' model_extra
-- (only keys the canonical contract does NOT map are extras), combined under
-- a row lock so concurrent workers never lose counts. sample_values is a
-- capped, deterministically-sorted distinct set; cardinality is exact until
-- the cap, then reported as capped (>= cap).
CREATE TABLE schema_gap_profiles (
    vertical           TEXT NOT NULL
                       CHECK (vertical IN ('restaurant', 'supermarket', 'pharmacy')),
    field_path         TEXT NOT NULL,
    occurrence_count   BIGINT NOT NULL DEFAULT 0,   -- payloads containing the field
    null_count         BIGINT NOT NULL DEFAULT 0,   -- ...of which carried null
    inferred_types     TEXT[] NOT NULL DEFAULT '{}', -- distinct type tags seen
    merchant_ids       TEXT[] NOT NULL DEFAULT '{}', -- merchant_count = len(this)
    sample_values      JSONB NOT NULL DEFAULT '[]', -- sorted distinct non-nulls, capped
    cardinality        INT NOT NULL DEFAULT 0,      -- len(sample_values)
    cardinality_capped BOOLEAN NOT NULL DEFAULT false,
    first_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (vertical, field_path)
);

-- The report reads one vertical at a time, ranked in SQL-agnostic Python
-- (deterministic tie-breaking lives in schema_report, not here).
CREATE INDEX schema_gap_profiles_vertical_idx ON schema_gap_profiles (vertical);
