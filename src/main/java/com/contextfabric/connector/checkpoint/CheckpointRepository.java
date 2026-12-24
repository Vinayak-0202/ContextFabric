package com.contextfabric.connector.checkpoint;

import java.util.Optional;
import java.util.UUID;

public interface CheckpointRepository {

    ConnectorCheckpoint getOrCreateCheckpoint(String tenantId, UUID sourceId, String streamName);

    Optional<ConnectorCheckpoint> findCheckpoint(String tenantId, UUID sourceId, String streamName);

    Optional<ConnectorCheckpoint> lockCheckpoint(String tenantId, UUID sourceId, String streamName);

    boolean advanceCheckpoint(ConnectorCheckpoint expected, String nextCursor);
}
