package com.contextfabric.processing;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import com.contextfabric.customer.Customer;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

final class ProcessingTestEvents implements AutoCloseable {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final JdbcClient jdbc;
    final String tenantId = UUID.randomUUID().toString();
    final UUID sourceId = UUID.randomUUID();

    ProcessingTestEvents(JdbcClient jdbc) {
        this.jdbc = jdbc;
        jdbc.sql("INSERT INTO tenants (id, name) VALUES (:id, 'Processing test tenant')")
                .param("id", tenantId).update();
        insertSource(sourceId);
    }

    UUID addSource() {
        UUID id = UUID.randomUUID();
        insertSource(id);
        return id;
    }

    private void insertSource(UUID id) {
        jdbc.sql("INSERT INTO sources (id, tenant_id, name, type) VALUES (:id, :tenant, 'Test CRM', 'REST')")
                .param("id", id).param("tenant", tenantId).update();
    }

    UUID addEvent() {
        return addEvent(sourceId, "customer.created", "CUS-101", "Alex", "alex@example.com", 1);
    }

    UUID addEvent(UUID source, String eventType, String customerId, String name, String email, long version) {
        String payload = JSON.createObjectNode()
                .put("customerId", customerId)
                .put("name", name)
                .put("email", email)
                .put("sourceVersion", version)
                .toString();
        return addEvent(source, eventType, payload);
    }

    UUID addEvent(UUID source, String eventType, String payload) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO raw_events (id, tenant_id, source_id, external_event_id, event_type, payload)
                VALUES (:id, :tenant, :source, :externalId, :eventType, CAST(:payload AS jsonb))
                """).param("id", id).param("tenant", tenantId).param("source", source)
                .param("externalId", id.toString()).param("eventType", eventType).param("payload", payload).update();
        return id;
    }

    Optional<Customer> customer(UUID source, String externalCustomerId) {
        return jdbc.sql("""
                SELECT id, tenant_id, source_id, external_customer_id, name, email,
                       source_version, last_event_id, created_at, updated_at
                FROM customers
                WHERE tenant_id = :tenant AND source_id = :source AND external_customer_id = :externalId
                """).param("tenant", tenantId).param("source", source).param("externalId", externalCustomerId)
                .query(Customer.class).optional();
    }

    WorkState state(UUID id) {
        return jdbc.sql("""
                SELECT status, attempt_count, available_at, lease_until, completed_at, last_error_code
                FROM raw_events WHERE id = :id
                """).param("id", id).query(WorkState.class).single();
    }

    OffsetDateTime databaseNow() {
        return jdbc.sql("SELECT statement_timestamp()").query(OffsetDateTime.class).single();
    }

    void makeRetryDue(UUID id) {
        jdbc.sql("UPDATE raw_events SET available_at = statement_timestamp() - INTERVAL '1 second' WHERE id = :id")
                .param("id", id).update();
    }

    void deferRetry(UUID id) {
        jdbc.sql("UPDATE raw_events SET available_at = statement_timestamp() + INTERVAL '1 hour' WHERE id = :id")
                .param("id", id).update();
    }

    void expireLease(UUID id) {
        jdbc.sql("UPDATE raw_events SET lease_until = statement_timestamp() - INTERVAL '1 second' WHERE id = :id")
                .param("id", id).update();
    }

    @Override
    public void close() {
        jdbc.sql("DELETE FROM customers WHERE tenant_id = :tenant").param("tenant", tenantId).update();
        jdbc.sql("DELETE FROM raw_events WHERE tenant_id = :tenant").param("tenant", tenantId).update();
        jdbc.sql("DELETE FROM sources WHERE tenant_id = :tenant").param("tenant", tenantId).update();
        jdbc.sql("DELETE FROM tenants WHERE id = :tenant").param("tenant", tenantId).update();
    }

    record WorkState(
            String status,
            int attemptCount,
            OffsetDateTime availableAt,
            OffsetDateTime leaseUntil,
            OffsetDateTime completedAt,
            String lastErrorCode
    ) {}
}
