ALTER TABLE raw_events
ADD CONSTRAINT uq_raw_events_tenant_source_id
UNIQUE (tenant_id, source_id, id);

CREATE TABLE customers (
    id UUID PRIMARY KEY,

    tenant_id VARCHAR(64) NOT NULL,

    source_id UUID NOT NULL,

    external_customer_id VARCHAR(200) NOT NULL,

    name VARCHAR(200) NOT NULL,

    email VARCHAR(320) NOT NULL,

    source_version BIGINT NOT NULL,

    last_event_id UUID NOT NULL,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_customer_source_identity
        UNIQUE (
            tenant_id,
            source_id,
            external_customer_id
        ),

    CONSTRAINT fk_customer_last_event
        FOREIGN KEY (tenant_id, source_id, last_event_id)
        REFERENCES raw_events (tenant_id, source_id, id),

    CONSTRAINT chk_customer_version
        CHECK (source_version > 0)
);
