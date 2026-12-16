package com.contextfabric.identity;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.contextfabric.identity.CustomerContextResponse.LinkedIdentity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcIdentityRepository implements IdentityRepository {

    private final JdbcClient jdbcClient;

    public JdbcIdentityRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public Optional<CustomerIdentityMapping> findMapping(String tenantId, UUID sourceCustomerId) {
        return jdbcClient.sql("""
                SELECT tenant_id, source_customer_id, canonical_customer_id, evidence_type, evidence_ref, linked_at
                FROM customer_identity_mappings
                WHERE tenant_id = :tenantId AND source_customer_id = :sourceCustomerId
                """)
                .param("tenantId", tenantId)
                .param("sourceCustomerId", sourceCustomerId)
                .query(CustomerIdentityMapping.class)
                .optional();
    }

    @Override
    public CanonicalCustomer createCanonicalCustomer(String tenantId, UUID canonicalCustomerId) {
        return jdbcClient.sql("""
                INSERT INTO canonical_customers (id, tenant_id)
                VALUES (:canonicalId, :tenantId)
                RETURNING id, tenant_id, created_at
                """)
                .param("canonicalId", canonicalCustomerId)
                .param("tenantId", tenantId)
                .query(CanonicalCustomer.class)
                .single();
    }

    @Override
    public Optional<CanonicalCustomer> findCanonicalCustomer(String tenantId, UUID canonicalCustomerId) {
        return jdbcClient.sql("""
                SELECT id, tenant_id, created_at FROM canonical_customers
                WHERE tenant_id = :tenantId AND id = :canonicalId
                """)
                .param("tenantId", tenantId)
                .param("canonicalId", canonicalCustomerId)
                .query(CanonicalCustomer.class)
                .optional();
    }

    @Override
    public CustomerIdentityMapping insertMapping(String tenantId, UUID sourceCustomerId, UUID canonicalCustomerId,
                                                 String evidenceRef) {
        return jdbcClient.sql("""
                INSERT INTO customer_identity_mappings (tenant_id, source_customer_id, canonical_customer_id,
                                                        evidence_type, evidence_ref)
                VALUES (:tenantId, :sourceCustomerId, :canonicalId, 'MANUAL_CONFIRMED', :evidenceRef)
                RETURNING tenant_id, source_customer_id, canonical_customer_id, evidence_type, evidence_ref, linked_at
                """)
                .param("tenantId", tenantId)
                .param("sourceCustomerId", sourceCustomerId)
                .param("canonicalId", canonicalCustomerId)
                .param("evidenceRef", evidenceRef)
                .query(CustomerIdentityMapping.class)
                .single();
    }

    @Override
    public Optional<CustomerContextResponse> findContext(String tenantId, UUID canonicalCustomerId) {
        return jdbcClient.sql("""
                SELECT customer.id AS source_customer_id, customer.source_id, customer.external_customer_id,
                       customer.name, customer.email, customer.source_version, customer.last_event_id,
                       customer.updated_at, mapping.linked_at
                FROM canonical_customers canonical
                LEFT JOIN customer_identity_mappings mapping
                    ON canonical.tenant_id = mapping.tenant_id AND canonical.id = mapping.canonical_customer_id
                LEFT JOIN customers customer
                    ON mapping.tenant_id = customer.tenant_id AND mapping.source_customer_id = customer.id
                WHERE canonical.tenant_id = :tenantId AND canonical.id = :canonicalId
                ORDER BY customer.source_id, customer.id
                """)
                .param("tenantId", tenantId)
                .param("canonicalId", canonicalCustomerId)
                .query(rows -> {
                    if (!rows.next()) {
                        return Optional.empty();
                    }
                    List<LinkedIdentity> identities = new ArrayList<>();
                    do {
                        UUID sourceCustomerId = rows.getObject("source_customer_id", UUID.class);
                        if (sourceCustomerId != null) {
                            identities.add(new LinkedIdentity(
                                    sourceCustomerId, rows.getObject("source_id", UUID.class),
                                    rows.getString("external_customer_id"), rows.getString("name"),
                                    rows.getString("email"), rows.getLong("source_version"),
                                    rows.getObject("last_event_id", UUID.class),
                                    rows.getObject("updated_at", OffsetDateTime.class),
                                    rows.getObject("linked_at", OffsetDateTime.class)));
                        }
                    } while (rows.next());
                    return Optional.of(new CustomerContextResponse(canonicalCustomerId, tenantId, identities));
                });
    }
}
