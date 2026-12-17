package com.contextfabric.connector.crm;

import java.util.ArrayList;
import java.util.List;

import tools.jackson.databind.JsonNode;

public record CrmChangePage(List<CrmChange> items, String nextCursor, boolean hasMore) {

    static CrmChangePage fromJson(JsonNode page, String previousCursor, int limit) {
        JsonNode items = page.path("items");
        JsonNode next = page.path("nextCursor");
        JsonNode more = page.path("hasMore");
        if (!items.isArray() || items.size() > limit || !more.isBoolean() || !next.isString()) {
            throw CrmException.invalidPage();
        }
        String cursor = next.stringValue();
        if (cursor.isBlank() || cursor.indexOf(0) >= 0 || (more.booleanValue() && cursor.equals(previousCursor))) {
            throw CrmException.invalidPage();
        }

        List<CrmChange> changes = new ArrayList<>(items.size());
        for (JsonNode item : items) {
            changes.add(CrmChange.fromJson(item));
        }
        return new CrmChangePage(List.copyOf(changes), cursor, more.booleanValue());
    }
}
