package com.contextfabric.processing;

import java.time.Instant;
import java.util.UUID;

import tools.jackson.databind.node.ObjectNode;

public record ClaimedEvent(
        UUID id,
        String tenantId,
        UUID sourceId,
        String eventType,
        ObjectNode payload,
        int attemptNumber,
        Instant leaseUntil
) {}
