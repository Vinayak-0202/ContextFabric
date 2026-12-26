package com.contextfabric.reconciliation;

import java.time.OffsetDateTime;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ReconciliationRunResponse(
        UUID runId, ReconciliationRunStatus status, long targetCheckpointRevision, long runRevision,
        int pagesProcessed, long checked, long matched, long missing, long conflicts, String reason,
        ReconciliationExecutionMode executionMode, Integer consecutiveFailures, String lastErrorCode,
        OffsetDateTime nextAttemptAt
) {}
