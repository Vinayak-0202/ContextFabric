package com.contextfabric.connector.scheduling;

import java.util.UUID;

public record ConnectorSyncClaim(String tenantId, UUID sourceId, String streamName,
                                 UUID leaseToken, int consecutiveFailures) {
}
