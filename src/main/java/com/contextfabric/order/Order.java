package com.contextfabric.order;

import java.time.OffsetDateTime;
import java.util.UUID;

public record Order(
        UUID id,
        UUID sourceId,
        String externalOrderId,
        String externalCustomerId,
        long amountMinor,
        String currency,
        OrderStatus status,
        long sourceVersion,
        UUID lastEventId,
        OffsetDateTime updatedAt
) {}
