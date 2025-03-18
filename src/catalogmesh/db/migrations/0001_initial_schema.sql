-- CatalogMesh initial schema.
-- Versioned migrations are applied in filename order by catalogmesh.db.migrate
-- and recorded in schema_migrations; never edit an applied file — add a new one.

CREATE TABLE merchants (
    merchant_id TEXT PRIMARY KEY,
    vertical    TEXT NOT NULL CHECK (vertical IN ('restaurant', 'supermarket', 'pharmacy')),
    name        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE ingestion_runs (
    run_id      BIGSERIAL PRIMARY KEY,
    merchant_id TEXT NOT NULL REFERENCES merchants (merchant_id),
    source      TEXT NOT NULL CHECK (source IN ('webhook', 'poll', 'csv', 'cli')),
    status      TEXT NOT NULL DEFAULT 'running'
                CHECK (status IN ('running', 'completed', 'failed')),
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);

-- Append-only event log: the recovery point for DLQ replay and forensics.
-- contract_version is the shape the payload arrived in; vertical is denormalized
-- so a replay needs no joins (the event carries its own context).
CREATE TABLE raw_payloads (
    payload_id        BIGSERIAL PRIMARY KEY,
    merchant_id       TEXT NOT NULL REFERENCES merchants (merchant_id),
    run_id            BIGINT REFERENCES ingestion_runs (run_id),
    vertical          TEXT NOT NULL
                      CHECK (vertical IN ('restaurant', 'supermarket', 'pharmacy')),
    contract_version  INT  NOT NULL CHECK (contract_version >= 1),
    idempotency_key   TEXT NOT NULL UNIQUE,
    payload           JSONB NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Immutability enforced by the database, not by application discipline.
CREATE FUNCTION raw_payloads_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'raw_payloads is append-only; attempted % of payload %',
        TG_OP, OLD.payload_id;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER raw_payloads_append_only
    BEFORE UPDATE OR DELETE ON raw_payloads
    FOR EACH ROW EXECUTE FUNCTION raw_payloads_append_only();

-- Live catalog, one row per (merchant, item). source_updated_at is the
-- watermark: the worker's UPSERT only applies events that are not older.
CREATE TABLE canonical_items (
    merchant_id       TEXT NOT NULL REFERENCES merchants (merchant_id),
    item_key          TEXT NOT NULL,
    contract_version  INT  NOT NULL,
    item              JSONB NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, item_key)
);

-- The queue (My Planning 005): claimed via FOR UPDATE SKIP LOCKED.
CREATE TABLE ingestion_jobs (
    job_id       BIGSERIAL PRIMARY KEY,
    payload_id   BIGINT NOT NULL REFERENCES raw_payloads (payload_id),
    merchant_id  TEXT NOT NULL REFERENCES merchants (merchant_id),
    status       TEXT NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'processing', 'done', 'dlq', 'failed')),
    attempts     INT NOT NULL DEFAULT 0,
    last_error   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at   TIMESTAMPTZ,
    processed_at TIMESTAMPTZ
);

-- Claims must scan pending rows only, not the whole table as it grows.
CREATE INDEX ingestion_jobs_pending_idx
    ON ingestion_jobs (job_id)
    WHERE status = 'pending';

-- Typed failure taxonomy; UNIQUE(payload_id, error_type) keeps retries
-- idempotent — a reprocessed payload never duplicates its DLQ record.
CREATE TABLE dlq_records (
    dlq_id       BIGSERIAL PRIMARY KEY,
    payload_id   BIGINT NOT NULL REFERENCES raw_payloads (payload_id),
    merchant_id  TEXT NOT NULL REFERENCES merchants (merchant_id),
    error_type   TEXT NOT NULL CHECK (error_type IN
                 ('SCHEMA_MISMATCH', 'STALE_EVENT', 'INVALID_PRICE', 'MISSING_GTIN')),
    error_detail TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    replayed_at  TIMESTAMPTZ,
    UNIQUE (payload_id, error_type)
);

CREATE INDEX dlq_records_error_type_idx ON dlq_records (error_type);
