CREATE TABLE source_connections (
    tenant_id VARCHAR(64) NOT NULL,
    source_id UUID NOT NULL,
    provider_code VARCHAR(50) NOT NULL,
    provider_account_id VARCHAR(200) NOT NULL,
    credential_ref VARCHAR(200) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (tenant_id, source_id),
    FOREIGN KEY (tenant_id, source_id) REFERENCES sources (tenant_id, id),
    CONSTRAINT uq_provider_account UNIQUE (provider_code, provider_account_id),
    CHECK (provider_code ~ '^[A-Z][A-Z0-9_]*$'),
    CHECK (provider_account_id ~ '^[a-z0-9][a-z0-9-]*$'),
    CHECK (credential_ref ~ '^[a-z0-9][a-z0-9-]*$')
);

-- Pre-V9 jobs have no approved account. Revoke outstanding leases without moving cursors.
UPDATE connector_sync_jobs
SET enabled = FALSE, lease_token = NULL, lease_until = NULL, updated_at = clock_timestamp()
WHERE enabled OR lease_token IS NOT NULL;
