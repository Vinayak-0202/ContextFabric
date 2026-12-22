package com.contextfabric.connector.connection;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class SourceConnectionRepository {

    private final JdbcClient jdbc;

    public SourceConnectionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public boolean insert(ConnectionContext connection) {
        return jdbc.sql("""
                INSERT INTO source_connections
                    (tenant_id, source_id, provider_code, provider_account_id, credential_ref)
                VALUES (:tenantId, :sourceId, :providerCode, :providerAccountId, :credentialRef)
                ON CONFLICT (provider_code, provider_account_id) DO NOTHING
                """).paramSource(connection).update() == 1;
    }

    public Optional<ConnectionContext> find(String tenantId, UUID sourceId) {
        return jdbc.sql("""
                SELECT tenant_id, source_id, provider_code, provider_account_id, credential_ref
                FROM source_connections WHERE tenant_id = :tenantId AND source_id = :sourceId
                """).param("tenantId", tenantId).param("sourceId", sourceId)
                .query(ConnectionContext.class).optional();
    }
}
