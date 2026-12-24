package com.contextfabric.reconciliation;

import java.util.List;
import java.util.UUID;

public record ReconciliationRepairResponse(
        UUID repairId,
        String streamName,
        long checkpointRevision,
        int requested,
        int inserted,
        int alreadyPresent,
        List<Result> results
) {
    public record Result(String externalEventId, RepairOutcome outcome) {}

    public ReconciliationRepairResponse {
        results = List.copyOf(results);
    }
}
