package com.contextfabric.reconciliation;

import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

// Internal persistence model. Only the response projection may cross the HTTP boundary.
record ReconciliationRun(
        UUID id, String tenantId, UUID sourceId, String streamName,
        ReconciliationRunStatus status, String targetCursor, long targetCheckpointRevision,
        String nextScanCursor, long runRevision, int pageSize, int maxPages, int pagesProcessed,
        long checkedCount, long matchedCount, long missingCount, long conflictCount, String reason
) {
    void requireStep(long expectedRevision) {
        if (status != ReconciliationRunStatus.RUNNING || runRevision != expectedRevision) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Run is closed or its revision changed");
        }
    }

    ReconciliationRunResponse response() {
        return new ReconciliationRunResponse(id, status, targetCheckpointRevision, runRevision, pagesProcessed,
                checkedCount, matchedCount, missingCount, conflictCount, reason);
    }
}
