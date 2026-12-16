package com.contextfabric.order;

public record OrderSnapshot(
        String externalOrderId,
        String externalCustomerId,
        long amountMinor,
        String currency,
        OrderStatus status,
        long sourceVersion
) {}
