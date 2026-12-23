package com.contextfabric.reconciliation;

import java.util.List;

import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;

public record ReconciliationReport(
        String streamName,
        ReconciliationStatus status,
        String mode,
        long checkpointRevision,
        int checked,
        int matched,
        int missing,
        int conflicts,
        List<Discrepancy> discrepancies
) {
    public ReconciliationReport {
        discrepancies = List.copyOf(discrepancies);
    }

    static ReconciliationReport skipped(ConnectorCheckpoint captured, ReconciliationStatus status) {
        return new ReconciliationReport(captured.streamName(), status, "PREVIEW", captured.revision(),
                0, 0, 0, 0, List.of());
    }
}
