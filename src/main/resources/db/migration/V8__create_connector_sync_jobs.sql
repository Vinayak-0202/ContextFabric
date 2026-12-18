CREATE TABLE connector_sync_jobs (
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,
    stream_name VARCHAR(100) NOT NULL,
    enabled BOOLEAN NOT NULL,
    interval_seconds INTEGER NOT NULL CHECK (interval_seconds BETWEEN 5 AND 3600),
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    last_success_at TIMESTAMPTZ,
    last_error_code VARCHAR(100),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),

    PRIMARY KEY (tenant_id, source_id, stream_name),
    FOREIGN KEY (tenant_id, source_id) REFERENCES sources (tenant_id, id),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL))
);

CREATE INDEX idx_connector_sync_jobs_due
    ON connector_sync_jobs (next_run_at, tenant_id, source_id, stream_name)
    WHERE enabled;
