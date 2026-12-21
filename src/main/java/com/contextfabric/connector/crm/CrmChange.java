package com.contextfabric.connector.crm;

import tools.jackson.databind.JsonNode;

import static com.contextfabric.connector.crm.ChangeFields.integer;
import static com.contextfabric.connector.crm.ChangeFields.string;

public record CrmChange(
        String changeId,
        String eventType,
        String customerId,
        String name,
        String email,
        long sourceVersion
) {
    static CrmChange fromJson(JsonNode item) {
        return new CrmChange(string(item, "changeId"), string(item, "eventType"),
                string(item, "customerId"), string(item, "name"), string(item, "email"), integer(item, "sourceVersion"));
    }
}
