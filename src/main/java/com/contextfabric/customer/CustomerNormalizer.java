package com.contextfabric.customer;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@Component
public class CustomerNormalizer {

    public CustomerSnapshot normalize(ObjectNode payload) {
        String externalCustomerId = requiredString(payload, "customerId", 200);
        String name = requiredString(payload, "name", 200);
        String email = requiredString(payload, "email", 320);

        JsonNode version = payload.path("sourceVersion");
        if (!version.isIntegralNumber() || !version.canConvertToLong() || version.longValue() <= 0) {
            throw new InvalidCustomerEventException("sourceVersion must be a positive 64-bit integer");
        }
        return new CustomerSnapshot(externalCustomerId, name, email, version.longValue());
    }

    private String requiredString(ObjectNode payload, String field, int maxLength) {
        JsonNode node = payload.path(field);
        if (!node.isString()) {
            throw new InvalidCustomerEventException(field + " must be a string");
        }
        String value = node.stringValue();
        if (value.isBlank() || value.codePointCount(0, value.length()) > maxLength) {
            throw new InvalidCustomerEventException(field + " must be nonblank and at most " + maxLength + " characters");
        }
        return value;
    }
}
