CREATE TABLE reconciliation_repairs (
    id UUID PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,
    stream_name VARCHAR(100) NOT NULL,
    captured_revision BIGINT NOT NULL CHECK (captured_revision > 0),
    requested_event_ids JSONB NOT NULL,
    inserted_count INTEGER NOT NULL CHECK (inserted_count >= 0),
    already_present_count INTEGER NOT NULL CHECK (already_present_count >= 0),
    results JSONB NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    FOREIGN KEY (tenant_id, source_id) REFERENCES source_connections (tenant_id, source_id),
    CHECK (jsonb_typeof(requested_event_ids) = 'array' AND jsonb_array_length(requested_event_ids) BETWEEN 1 AND 100),
    CHECK (jsonb_typeof(results) = 'array' AND jsonb_array_length(results) = jsonb_array_length(requested_event_ids)),
    CHECK (inserted_count + already_present_count = jsonb_array_length(results))
);

CREATE INDEX idx_reconciliation_repairs_history
    ON reconciliation_repairs (tenant_id, source_id, stream_name, completed_at DESC);
