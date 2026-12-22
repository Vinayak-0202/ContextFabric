package com.contextfabric.connector.scheduling;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface ConnectorSyncJobRepository {

    ConnectorSyncJob configure(String tenantId, UUID sourceId, String streamName, boolean enabled, int intervalSeconds);

    Optional<ConnectorSyncJob> find(String tenantId, UUID sourceId, String streamName);

    Optional<ConnectorSyncClaim> claimNext();

    boolean lockOwnedJob(ConnectorSyncClaim claim);

    boolean markSucceeded(ConnectorSyncClaim claim, boolean continuePaging);

    boolean defer(ConnectorSyncClaim claim, Instant eligibleAt, boolean providerRejected);

    boolean markFailed(ConnectorSyncClaim claim, ConnectorRetryPolicy.Decision decision);
}
