package com.contextfabric.ingestion;

import java.io.StringWriter;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.util.JsonGeneratorDelegate;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@Repository
public class JdbcRawEventRepository implements RawEventRepository {

    private static final RowMapper<EventReceipt> RECEIPT_MAPPER = (row, rowNum) -> new EventReceipt(
            row.getObject("id", UUID.class),
            row.getString("external_event_id"),
            row.getString("event_type"),
            EventStatus.valueOf(row.getString("status")),
            row.getObject("received_at", OffsetDateTime.class).toInstant()
    );

    private final JdbcClient jdbcClient;
    private final JsonMapper jsonMapper;

    public JdbcRawEventRepository(JdbcClient jdbcClient, JsonMapper jsonMapper) {
        this.jdbcClient = jdbcClient;
        this.jsonMapper = jsonMapper;
    }

    @Override
    public Optional<EventReceipt> insertIfAbsent(RawEvent event) {
        return jdbcClient.sql("""
                INSERT INTO raw_events (id, tenant_id, source_id, external_event_id, event_type,
                                        payload, status, received_at)
                VALUES (:id, :tenantId, :sourceId, :externalEventId, :eventType,
                        CAST(:payload AS jsonb), :status, :receivedAt)
                ON CONFLICT ON CONSTRAINT uq_raw_events_identity DO NOTHING
                RETURNING id, external_event_id, event_type, status, received_at
                """)
                .param("id", event.id())
                .param("tenantId", event.tenantId())
                .param("sourceId", event.sourceId())
                .param("externalEventId", event.externalEventId())
                .param("eventType", event.eventType())
                .param("payload", serializePayload(event.payload()))
                .param("status", event.status().name())
                .param("receivedAt", event.receivedAt().atOffset(ZoneOffset.UTC))
                .query(RECEIPT_MAPPER)
                .optional();
    }

    private String serializePayload(ObjectNode payload) {
        StringWriter output = new StringWriter();
        try (JsonGenerator generator = new JsonGeneratorDelegate(jsonMapper.createGenerator(output)) {
            @Override
            public JsonGenerator writeNumber(BigDecimal value) {
                // Keep a fractional digit when JSONB would print a decimal such as 2e0 as an integer.
                // Larger magnitudes already fail 64-bit validation, so avoid expanding those exponents here.
                if (value.scale() <= 0 && (value.signum() == 0 || value.precision() - (long) value.scale() <= 19)) {
                    return super.writeNumber(value.setScale(1));
                }
                return super.writeNumber(value);
            }
        }) {
            jsonMapper.writeValue(generator, payload);
        }
        return output.toString();
    }

    @Override
    public Optional<RawEvent> findByExternalIdentity(String tenantId, UUID sourceId, String externalEventId) {
        return findByExternalIdentities(tenantId, sourceId, List.of(externalEventId)).stream().findFirst();
    }

    @Override
    public List<RawEvent> findByExternalIdentities(String tenantId, UUID sourceId, Collection<String> externalEventIds) {
        if (externalEventIds.isEmpty()) {
            return List.of();
        }
        return jdbcClient.sql("""
                SELECT id, external_event_id, event_type, payload, status, received_at
                FROM raw_events
                WHERE tenant_id = :tenantId AND source_id = :sourceId AND external_event_id IN (:eventIds)
                """)
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("eventIds", externalEventIds)
                .query((row, rowNum) -> {
                    EventReceipt receipt = RECEIPT_MAPPER.mapRow(row, rowNum);
                    return new RawEvent(receipt.id(), tenantId, sourceId, receipt.externalEventId(),
                            receipt.eventType(), jsonMapper.readValue(row.getString("payload"), ObjectNode.class),
                            receipt.status(), receipt.receivedAt());
                })
                .list();
    }

    @Override
    public Optional<EventReceipt> findById(String tenantId, UUID sourceId, UUID eventId) {
        return jdbcClient.sql("""
                SELECT id, external_event_id, event_type, status, received_at
                FROM raw_events
                WHERE tenant_id = :tenantId AND source_id = :sourceId AND id = :eventId
                """)
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("eventId", eventId)
                .query(RECEIPT_MAPPER)
                .optional();
    }
}
