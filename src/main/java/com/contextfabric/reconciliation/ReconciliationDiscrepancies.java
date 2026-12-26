package com.contextfabric.reconciliation;

import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ReconciliationDiscrepancies(
        UUID runId, ReconciliationRunStatus status, boolean provisional, List<Item> items, String nextAfter
) {
    public record Item(String externalEventId, ReconciliationEventOutcome outcome, int pageNumber) {}
}
