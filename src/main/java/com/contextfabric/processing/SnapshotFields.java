package com.contextfabric.processing;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

public final class SnapshotFields {

    private SnapshotFields() {}

    public static String requiredString(ObjectNode payload, String field, int maxLength) {
        JsonNode node = payload.path(field);
        if (!node.isString()) {
            throw new InvalidBusinessEventException(field + " must be a string");
        }
        String value = node.stringValue();
        if (value.isBlank() || value.codePointCount(0, value.length()) > maxLength) {
            throw new InvalidBusinessEventException(field + " must be nonblank and at most " + maxLength + " characters");
        }
        return value;
    }

    public static long requiredLong(ObjectNode payload, String field) {
        JsonNode node = payload.path(field);
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new InvalidBusinessEventException(field + " must be a 64-bit integer");
        }
        return node.longValue();
    }

    public static long requiredVersion(ObjectNode payload) {
        long version = requiredLong(payload, "sourceVersion");
        if (version <= 0) {
            throw new InvalidBusinessEventException("sourceVersion must be positive");
        }
        return version;
    }

    public static <E extends Enum<E>> E requiredEnum(ObjectNode payload, String field, int maxLength, Class<E> type) {
        String value = requiredString(payload, field, maxLength);
        try {
            return Enum.valueOf(type, value);
        } catch (IllegalArgumentException failure) {
            throw new InvalidBusinessEventException(field + " is not supported");
        }
    }
}
