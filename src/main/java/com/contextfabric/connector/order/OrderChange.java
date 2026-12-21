package com.contextfabric.connector.order;

import tools.jackson.databind.JsonNode;

import static com.contextfabric.connector.crm.ChangeFields.integer;
import static com.contextfabric.connector.crm.ChangeFields.string;

public record OrderChange(
        String changeId,
        String eventType,
        String orderId,
        String customerId,
        long amountMinor,
        String currency,
        String status,
        long sourceVersion
) {
    static OrderChange fromJson(JsonNode item) {
        return new OrderChange(string(item, "changeId"), string(item, "eventType"),
                string(item, "orderId"), string(item, "customerId"), integer(item, "amountMinor"),
                string(item, "currency"), string(item, "status"), integer(item, "sourceVersion"));
    }
}
