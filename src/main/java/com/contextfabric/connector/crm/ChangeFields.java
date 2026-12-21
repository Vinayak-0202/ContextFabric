package com.contextfabric.connector.crm;

import tools.jackson.databind.JsonNode;

public final class ChangeFields {

    private ChangeFields() {}

    public static String string(JsonNode item, String field) {
        JsonNode value = item.path(field);
        if (!value.isString() || value.stringValue().indexOf(0) >= 0) {
            throw CrmException.invalidPage();
        }
        return value.stringValue();
    }

    public static long integer(JsonNode item, String field) {
        JsonNode value = item.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw CrmException.invalidPage();
        }
        return value.longValue();
    }
}
