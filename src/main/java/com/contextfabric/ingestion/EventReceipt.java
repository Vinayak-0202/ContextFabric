package com.contextfabric.ingestion;

import java.time.Instant;
import java.util.UUID;

public record EventReceipt(
        UUID id,
        String externalEventId,
        String eventType,
        EventStatus status,
        Instant receivedAt
) {}
