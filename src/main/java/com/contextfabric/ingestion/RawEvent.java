package com.contextfabric.ingestion;

import java.time.Instant;
import java.util.UUID;

import tools.jackson.databind.node.ObjectNode;

public record RawEvent(
        UUID id,
        String tenantId,
        UUID sourceId,
        String externalEventId,
        String eventType,
        ObjectNode payload,
        EventStatus status,
        Instant receivedAt
) {
    public EventReceipt receipt() {
        return new EventReceipt(id, externalEventId, eventType, status, receivedAt);
    }
}
