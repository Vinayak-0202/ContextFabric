package com.contextfabric.order;

import java.util.List;
import java.util.UUID;

import com.contextfabric.processing.InvalidBusinessEventException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcOrderRepository implements OrderRepository {

    private final JdbcClient jdbcClient;

    public JdbcOrderRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void applySnapshot(String tenantId, UUID sourceId, UUID eventId, OrderSnapshot snapshot) {
        int changed = jdbcClient.sql("""
                INSERT INTO orders (id, tenant_id, source_id, external_order_id, external_customer_id,
                                    amount_minor, currency, status, source_version, last_event_id)
                VALUES (:id, :tenantId, :sourceId, :externalOrderId, :externalCustomerId,
                        :amountMinor, :currency, :status, :sourceVersion, :eventId)
                ON CONFLICT (tenant_id, source_id, external_order_id) DO UPDATE
                SET external_customer_id = EXCLUDED.external_customer_id,
                    amount_minor = EXCLUDED.amount_minor,
                    currency = EXCLUDED.currency,
                    status = EXCLUDED.status,
                    source_version = EXCLUDED.source_version,
                    last_event_id = EXCLUDED.last_event_id,
                    updated_at = clock_timestamp()
                WHERE EXCLUDED.source_version > orders.source_version
                """)
                .param("id", UUID.randomUUID())
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("externalOrderId", snapshot.externalOrderId())
                .param("externalCustomerId", snapshot.externalCustomerId())
                .param("amountMinor", snapshot.amountMinor())
                .param("currency", snapshot.currency())
                .param("status", snapshot.status().name())
                .param("sourceVersion", snapshot.sourceVersion())
                .param("eventId", eventId)
                .update();
        if (changed == 0) {
            // Even when the version predicate rejects the update, the upsert holds the row lock.
            OrderSnapshot current = jdbcClient.sql("""
                    SELECT external_order_id, external_customer_id, amount_minor, currency, status, source_version
                    FROM orders
                    WHERE tenant_id = :tenantId AND source_id = :sourceId AND external_order_id = :externalOrderId
                    """)
                    .param("tenantId", tenantId)
                    .param("sourceId", sourceId)
                    .param("externalOrderId", snapshot.externalOrderId())
                    .query(OrderSnapshot.class)
                    .single();
            if (current.sourceVersion() == snapshot.sourceVersion() && !current.equals(snapshot)) {
                throw new InvalidBusinessEventException("Order content conflicts with the stored source version");
            }
        }
    }

    @Override
    public List<Order> findRecentByCanonicalCustomer(String tenantId, UUID canonicalId, int limit) {
        return jdbcClient.sql("""
                SELECT o.id, o.source_id, o.external_order_id, o.external_customer_id, o.amount_minor,
                       o.currency, o.status, o.source_version, o.last_event_id, o.updated_at
                FROM customer_identity_mappings m
                JOIN customers c ON m.tenant_id = c.tenant_id AND m.source_customer_id = c.id
                JOIN orders o ON c.tenant_id = o.tenant_id AND c.source_id = o.source_id
                             AND c.external_customer_id = o.external_customer_id
                WHERE m.tenant_id = :tenantId AND m.canonical_customer_id = :canonicalId
                ORDER BY o.updated_at DESC, o.id DESC
                LIMIT :limit
                """)
                .param("tenantId", tenantId)
                .param("canonicalId", canonicalId)
                .param("limit", limit)
                .query(Order.class)
                .list();
    }
}
