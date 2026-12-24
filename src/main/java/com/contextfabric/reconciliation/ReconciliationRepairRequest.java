package com.contextfabric.reconciliation;

import java.util.LinkedHashSet;
import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

public record ReconciliationRepairRequest(long expectedCheckpointRevision, List<String> externalEventIds) {

    // Read the JSON types explicitly so a decimal revision or a numeric ID cannot be coerced.
    static ReconciliationRepairRequest parse(JsonNode body, int pageSize) {
        var revision = body.path("expectedCheckpointRevision");
        var ids = body.path("externalEventIds");
        if (!body.isObject() || body.size() != 2 || !revision.isIntegralNumber()
                || !revision.canConvertToLong() || revision.longValue() <= 0
                || !ids.isArray() || ids.isEmpty() || ids.size() > pageSize) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Supply only a positive integer expectedCheckpointRevision and 1 to " + pageSize + " externalEventIds");
        }

        var requested = new LinkedHashSet<String>();
        for (var id : ids) {
            String value = id.isString() ? id.stringValue() : null;
            if (value == null || value.isBlank() || value.length() > 200
                    || value.indexOf(0) >= 0 || !requested.add(value)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Event IDs must be unique nonblank strings of at most 200 characters");
            }
        }
        return new ReconciliationRepairRequest(revision.longValue(), List.copyOf(requested));
    }
}
