ALTER TABLE customers
ADD CONSTRAINT uq_customers_tenant_id_id
UNIQUE (tenant_id, id);

CREATE TABLE canonical_customers (

    id UUID PRIMARY KEY,

    tenant_id VARCHAR(64) NOT NULL
        REFERENCES tenants(id),

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_canonical_tenant_id_id
        UNIQUE (tenant_id, id)
);

CREATE TABLE customer_identity_mappings (

    tenant_id VARCHAR(64) NOT NULL,

    source_customer_id UUID NOT NULL,

    canonical_customer_id UUID NOT NULL,

    evidence_type VARCHAR(30) NOT NULL,

    evidence_ref VARCHAR(200) NOT NULL,

    linked_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (tenant_id, source_customer_id),

    CONSTRAINT fk_identity_source_customer
        FOREIGN KEY (tenant_id, source_customer_id)
        REFERENCES customers (tenant_id, id),

    CONSTRAINT fk_identity_canonical_customer
        FOREIGN KEY (tenant_id, canonical_customer_id)
        REFERENCES canonical_customers (tenant_id, id),

    CONSTRAINT chk_identity_evidence_type
        CHECK (evidence_type = 'MANUAL_CONFIRMED')
);

CREATE INDEX idx_identity_canonical_lookup
ON customer_identity_mappings (
    tenant_id,
    canonical_customer_id,
    source_customer_id
);