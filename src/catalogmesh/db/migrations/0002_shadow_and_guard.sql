-- Shadow staging for bulk/poll syncs + blast-radius safety gate.

-- Staged candidate state for one sync run. Rows live here while the run is
-- being processed and evaluated; they reach canonical_items only through an
-- approved publish (guard.finalize_run / guard.approve_run).
CREATE TABLE shadow_items (
    run_id            BIGINT NOT NULL REFERENCES ingestion_runs (run_id),
    merchant_id       TEXT NOT NULL REFERENCES merchants (merchant_id),
    item_key          TEXT NOT NULL,
    contract_version  INT NOT NULL,
    item              JSONB NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL,
    staged_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, merchant_id, item_key)
);

-- Per-merchant blast-radius thresholds; merchants without a row use these
-- defaults (the tuned production values).
CREATE TABLE blast_radius_policies (
    merchant_id            TEXT PRIMARY KEY REFERENCES merchants (merchant_id),
    max_deactivated_pct    NUMERIC NOT NULL DEFAULT 25,
    max_zero_price_pct     NUMERIC NOT NULL DEFAULT 5,
    max_price_ratio        NUMERIC NOT NULL DEFAULT 3.0,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Run lifecycle grows the human-gate states; pending/processing/done/etc.
-- of ingestion_jobs are untouched (separate table, separate constraint).
ALTER TABLE ingestion_runs DROP CONSTRAINT ingestion_runs_status_check;
ALTER TABLE ingestion_runs ADD CONSTRAINT ingestion_runs_status_check
    CHECK (status IN (
        'running',                 -- open, still ingesting/processing
        'completed',               -- diff passed the policy, publish committed
        'failed',                  -- transport or processing failure
        'blocked_pending_approval',-- policy tripped; live untouched, shadow kept
        'approved',                -- on-call approved: shadow committed to live
        'rolled_back'              -- on-call discarded the staged sync
    ));
