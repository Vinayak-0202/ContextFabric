package com.contextfabric.reconciliation;

import java.time.OffsetDateTime;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

// Internal persistence model. Only the response projection may cross the HTTP boundary.
record ReconciliationRun(
        UUID id, String tenantId, UUID sourceId, String streamName,
        ReconciliationRunStatus status, String targetCursor, long targetCheckpointRevision,
        String nextScanCursor, long runRevision, int pageSize, int maxPages, int pagesProcessed,
        long checkedCount, long matchedCount, long missingCount, long conflictCount, String reason,
        ReconciliationExecutionMode executionMode, UUID leaseToken, int consecutiveFailures, String lastErrorCode,
        OffsetDateTime nextAttemptAt
) {
    boolean automatic() {
        return executionMode == ReconciliationExecutionMode.AUTOMATIC;
    }

    void requireStep(long expectedRevision) {
        if (automatic()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Automatic runs are managed by the scheduler");
        }
        if (status != ReconciliationRunStatus.RUNNING || runRevision != expectedRevision) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Run is closed or its revision changed");
        }
    }

    ReconciliationRunResponse response() {
        return response(null);
    }

    ReconciliationRunResponse progress() {
        return response(nextAttemptAt);
    }

    private ReconciliationRunResponse response(OffsetDateTime due) {
        return new ReconciliationRunResponse(id, status, targetCheckpointRevision, runRevision, pagesProcessed,
                checkedCount, matchedCount, missingCount, conflictCount, reason,
                automatic() ? executionMode : null, automatic() ? consecutiveFailures : null, lastErrorCode, due);
    }
}
