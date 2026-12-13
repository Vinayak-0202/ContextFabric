ALTER TABLE sources
ADD CONSTRAINT uq_sources_tenant_id_id
UNIQUE (tenant_id, id);

CREATE TABLE raw_events (

    id UUID PRIMARY KEY,

    tenant_id VARCHAR(64) NOT NULL,

    source_id UUID NOT NULL,

    external_event_id VARCHAR(200) NOT NULL,

    event_type VARCHAR(100) NOT NULL,

    payload JSONB NOT NULL,

    status VARCHAR(30) NOT NULL DEFAULT 'RECEIVED',

    received_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_raw_events_source
        FOREIGN KEY (tenant_id, source_id)
        REFERENCES sources (tenant_id, id),

    CONSTRAINT uq_raw_events_identity
        UNIQUE (tenant_id, source_id, external_event_id),

    CONSTRAINT chk_raw_events_payload
        CHECK (jsonb_typeof(payload) = 'object'),

    CONSTRAINT chk_raw_events_status
        CHECK (status IN ('RECEIVED'))
);