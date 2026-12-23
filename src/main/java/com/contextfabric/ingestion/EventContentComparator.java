package com.contextfabric.ingestion;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/** Compares content once the caller has matched the tenant, source and external event ID. */
@Component
public class EventContentComparator {

    public boolean equivalent(RawEvent existing, IngestEventRequest incoming) {
        return existing.eventType().equals(incoming.eventType())
                && existing.payload().equals(EventContentComparator::compareJsonValues, incoming.payload());
    }

    private static int compareJsonValues(JsonNode first, JsonNode second) {
        // JSONB compares numbers by value across representations such as 1 and 1.0.
        if (first.isNumber() && second.isNumber()) {
            return first.decimalValue().compareTo(second.decimalValue());
        }
        return first.equals(second) ? 0 : 1;
    }
}
