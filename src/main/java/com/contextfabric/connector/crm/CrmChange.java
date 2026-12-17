package com.contextfabric.connector.crm;

import tools.jackson.databind.JsonNode;

public record CrmChange(
        String changeId,
        String eventType,
        String customerId,
        String name,
        String email,
        long sourceVersion
) {
    static CrmChange fromJson(JsonNode item) {
        JsonNode version = item.path("sourceVersion");
        if (!version.isIntegralNumber() || !version.canConvertToLong()) {
            throw CrmException.invalidPage();
        }
        return new CrmChange(string(item, "changeId"), string(item, "eventType"),
                string(item, "customerId"), string(item, "name"), string(item, "email"), version.longValue());
    }

    private static String string(JsonNode item, String field) {
        JsonNode value = item.path(field);
        if (!value.isString() || value.stringValue().indexOf(0) >= 0) {
            throw CrmException.invalidPage();
        }
        return value.stringValue();
    }
}
