CREATE TABLE orders (
    id UUID PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,

    external_order_id VARCHAR(200) NOT NULL,
    external_customer_id VARCHAR(200) NOT NULL,

    amount_minor BIGINT NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(30) NOT NULL,

    source_version BIGINT NOT NULL,
    last_event_id UUID NOT NULL,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_order_source_identity
        UNIQUE (tenant_id, source_id, external_order_id),

    CONSTRAINT fk_order_last_event
        FOREIGN KEY (tenant_id, source_id, last_event_id)
        REFERENCES raw_events (tenant_id, source_id, id),

    CONSTRAINT chk_order_amount
        CHECK (amount_minor >= 0),

    CONSTRAINT chk_order_currency
        CHECK (currency IN ('INR', 'USD')),

    CONSTRAINT chk_order_version
        CHECK (source_version > 0),

    CONSTRAINT chk_order_status
        CHECK (status IN (
            'CREATED', 'PAID', 'SHIPPED',
            'DELIVERED', 'CANCELLED'
        ))
);

CREATE TABLE support_tickets (
    id UUID PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,

    external_ticket_id VARCHAR(200) NOT NULL,
    external_customer_id VARCHAR(200) NOT NULL,

    subject VARCHAR(300) NOT NULL,
    priority VARCHAR(20) NOT NULL,
    status VARCHAR(30) NOT NULL,

    source_version BIGINT NOT NULL,
    last_event_id UUID NOT NULL,

    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_ticket_source_identity
        UNIQUE (tenant_id, source_id, external_ticket_id),

    CONSTRAINT fk_ticket_last_event
        FOREIGN KEY (tenant_id, source_id, last_event_id)
        REFERENCES raw_events (tenant_id, source_id, id),

    CONSTRAINT chk_ticket_version
        CHECK (source_version > 0),

    CONSTRAINT chk_ticket_priority
        CHECK (priority IN ('LOW', 'MEDIUM', 'HIGH')),

    CONSTRAINT chk_ticket_status
        CHECK (status IN (
            'OPEN', 'IN_PROGRESS', 'RESOLVED', 'CLOSED'
        ))
);

CREATE INDEX idx_orders_customer_lookup
ON orders (tenant_id, source_id, external_customer_id);

CREATE INDEX idx_tickets_customer_lookup
ON support_tickets (
    tenant_id, source_id, external_customer_id
);