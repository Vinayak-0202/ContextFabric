package com.contextfabric.processing;

import java.time.OffsetDateTime;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;

final class ProcessingTestEvents implements AutoCloseable {

    private final JdbcClient jdbc;
    final String tenantId = UUID.randomUUID().toString();
    final UUID sourceId = UUID.randomUUID();

    ProcessingTestEvents(JdbcClient jdbc) {
        this.jdbc = jdbc;
        jdbc.sql("INSERT INTO tenants (id, name) VALUES (:id, 'Processing test tenant')")
                .param("id", tenantId).update();
        jdbc.sql("INSERT INTO sources (id, tenant_id, name, type) VALUES (:id, :tenant, 'Test CRM', 'REST')")
                .param("id", sourceId).param("tenant", tenantId).update();
    }

    UUID addEvent() {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO raw_events (id, tenant_id, source_id, external_event_id, event_type, payload)
                VALUES (:id, :tenant, :source, :externalId, 'customer.created', '{"customerId":"CUS-101"}'::jsonb)
                """).param("id", id).param("tenant", tenantId).param("source", sourceId)
                .param("externalId", id.toString()).update();
        return id;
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
        jdbc.sql("DELETE FROM raw_events WHERE tenant_id = :tenant").param("tenant", tenantId).update();
        jdbc.sql("DELETE FROM sources WHERE id = :source").param("source", sourceId).update();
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
