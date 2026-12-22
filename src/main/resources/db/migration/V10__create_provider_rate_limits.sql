-- V9 binds an account to one source. Every stream on that connection shares this bucket.
CREATE TABLE provider_rate_limits (
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0),
    refill_per_second NUMERIC(24, 12) NOT NULL
        CHECK (refill_per_second > 0 AND refill_per_second <> 'NaN'::numeric),
    tokens NUMERIC NOT NULL CHECK (tokens BETWEEN 0 AND capacity),
    last_refill_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    blocked_until TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, source_id),
    FOREIGN KEY (tenant_id, source_id) REFERENCES source_connections (tenant_id, source_id)
);
