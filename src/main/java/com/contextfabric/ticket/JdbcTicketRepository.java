package com.contextfabric.ticket;

import java.util.List;
import java.util.UUID;

import com.contextfabric.processing.InvalidBusinessEventException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcTicketRepository implements TicketRepository {

    private final JdbcClient jdbcClient;

    public JdbcTicketRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void applySnapshot(String tenantId, UUID sourceId, UUID eventId, TicketSnapshot snapshot) {
        int changed = jdbcClient.sql("""
                INSERT INTO support_tickets (id, tenant_id, source_id, external_ticket_id, external_customer_id,
                                             subject, priority, status, source_version, last_event_id)
                VALUES (:id, :tenantId, :sourceId, :externalTicketId, :externalCustomerId,
                        :subject, :priority, :status, :sourceVersion, :eventId)
                ON CONFLICT (tenant_id, source_id, external_ticket_id) DO UPDATE
                SET external_customer_id = EXCLUDED.external_customer_id,
                    subject = EXCLUDED.subject,
                    priority = EXCLUDED.priority,
                    status = EXCLUDED.status,
                    source_version = EXCLUDED.source_version,
                    last_event_id = EXCLUDED.last_event_id,
                    updated_at = clock_timestamp()
                WHERE EXCLUDED.source_version > support_tickets.source_version
                """)
                .param("id", UUID.randomUUID())
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("externalTicketId", snapshot.externalTicketId())
                .param("externalCustomerId", snapshot.externalCustomerId())
                .param("subject", snapshot.subject())
                .param("priority", snapshot.priority().name())
                .param("status", snapshot.status().name())
                .param("sourceVersion", snapshot.sourceVersion())
                .param("eventId", eventId)
                .update();
        if (changed == 0) {
            // The row locked by the upsert cannot change before this comparison.
            TicketSnapshot current = jdbcClient.sql("""
                    SELECT external_ticket_id, external_customer_id, subject, priority, status, source_version
                    FROM support_tickets
                    WHERE tenant_id = :tenantId AND source_id = :sourceId AND external_ticket_id = :externalTicketId
                    """)
                    .param("tenantId", tenantId)
                    .param("sourceId", sourceId)
                    .param("externalTicketId", snapshot.externalTicketId())
                    .query(TicketSnapshot.class)
                    .single();
            if (current.sourceVersion() == snapshot.sourceVersion() && !current.equals(snapshot)) {
                throw new InvalidBusinessEventException("Ticket content conflicts with the stored source version");
            }
        }
    }

    @Override
    public List<SupportTicket> findRecentByCanonicalCustomer(String tenantId, UUID canonicalId, int limit) {
        return jdbcClient.sql("""
                SELECT t.id, t.source_id, t.external_ticket_id, t.external_customer_id, t.subject,
                       t.priority, t.status, t.source_version, t.last_event_id, t.updated_at
                FROM customer_identity_mappings m
                JOIN customers c ON m.tenant_id = c.tenant_id AND m.source_customer_id = c.id
                JOIN support_tickets t ON c.tenant_id = t.tenant_id AND c.source_id = t.source_id
                                      AND c.external_customer_id = t.external_customer_id
                WHERE m.tenant_id = :tenantId AND m.canonical_customer_id = :canonicalId
                ORDER BY t.updated_at DESC, t.id DESC
                LIMIT :limit
                """)
                .param("tenantId", tenantId)
                .param("canonicalId", canonicalId)
                .param("limit", limit)
                .query(SupportTicket.class)
                .list();
    }
}
