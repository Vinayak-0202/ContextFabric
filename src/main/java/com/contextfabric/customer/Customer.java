package com.contextfabric.customer;

import java.time.OffsetDateTime;
import java.util.UUID;

public record Customer(
        UUID id,
        String tenantId,
        UUID sourceId,
        String externalCustomerId,
        String name,
        String email,
        long sourceVersion,
        UUID lastEventId,
        OffsetDateTime createdAt,
        OffsetDateTime updatedAt
) {}
