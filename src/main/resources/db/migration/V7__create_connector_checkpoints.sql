CREATE TABLE connector_checkpoints (
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,
    stream_name VARCHAR(100) NOT NULL,

    cursor_value TEXT,

    revision BIGINT NOT NULL DEFAULT 0,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (
        tenant_id,
        source_id,
        stream_name
    ),

    CHECK (revision >= 0),

    FOREIGN KEY (tenant_id, source_id)
        REFERENCES sources (tenant_id, id)
);
