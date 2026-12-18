package com.contextfabric.connector.scheduling;

import java.time.OffsetDateTime;
import java.util.UUID;

public record ConnectorSyncJob(
        String tenantId,
        UUID sourceId,
        String streamName,
        boolean enabled,
        int intervalSeconds,
        OffsetDateTime nextRunAt,
        OffsetDateTime lastSuccessAt,
        int consecutiveFailures,
        String lastErrorCode
) {
}
