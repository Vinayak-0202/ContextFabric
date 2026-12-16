package com.contextfabric.customer;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcCustomerRepository implements CustomerRepository {

    private final JdbcClient jdbcClient;

    public JdbcCustomerRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public Optional<Customer> findById(String tenantId, UUID sourceId, UUID customerId) {
        return jdbcClient.sql("""
                SELECT id, tenant_id, source_id, external_customer_id, name, email,
                       source_version, last_event_id, created_at, updated_at
                FROM customers
                WHERE tenant_id = :tenantId AND source_id = :sourceId AND id = :customerId
                """)
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("customerId", customerId)
                .query(Customer.class)
                .optional();
    }

    @Override
    public boolean lockByTenantAndId(String tenantId, UUID customerId) {
        return jdbcClient.sql("""
                SELECT id FROM customers
                WHERE tenant_id = :tenantId AND id = :customerId
                FOR UPDATE
                """)
                .param("tenantId", tenantId)
                .param("customerId", customerId)
                .query(UUID.class)
                .optional().isPresent();
    }

    @Override
    public void applySnapshot(String tenantId, UUID sourceId, UUID eventId, CustomerSnapshot snapshot) {
        int changed = jdbcClient.sql("""
                INSERT INTO customers (id, tenant_id, source_id, external_customer_id, name, email,
                                       source_version, last_event_id)
                VALUES (:id, :tenantId, :sourceId, :externalCustomerId, :name, :email, :sourceVersion, :eventId)
                ON CONFLICT (tenant_id, source_id, external_customer_id) DO UPDATE
                SET name = EXCLUDED.name,
                    email = EXCLUDED.email,
                    source_version = EXCLUDED.source_version,
                    last_event_id = EXCLUDED.last_event_id,
                    updated_at = clock_timestamp()
                WHERE EXCLUDED.source_version > customers.source_version
                """)
                .param("id", UUID.randomUUID())
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("externalCustomerId", snapshot.externalCustomerId())
                .param("name", snapshot.name())
                .param("email", snapshot.email())
                .param("sourceVersion", snapshot.sourceVersion())
                .param("eventId", eventId)
                .update();
        if (changed == 0) {
            // The upsert holds the conflicting row's lock until the processing transaction ends.
            Customer current = jdbcClient.sql("""
                    SELECT id, tenant_id, source_id, external_customer_id, name, email,
                           source_version, last_event_id, created_at, updated_at
                    FROM customers
                    WHERE tenant_id = :tenantId AND source_id = :sourceId AND external_customer_id = :externalCustomerId
                    """)
                    .param("tenantId", tenantId)
                    .param("sourceId", sourceId)
                    .param("externalCustomerId", snapshot.externalCustomerId())
                    .query(Customer.class)
                    .single();
            if (current.sourceVersion() == snapshot.sourceVersion()
                    && (!current.name().equals(snapshot.name()) || !current.email().equals(snapshot.email()))) {
                throw new InvalidCustomerEventException("Customer content conflicts with the stored source version");
            }
        }
    }
}
