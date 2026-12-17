package com.contextfabric.connector.checkpoint;

import java.util.UUID;

public record ConnectorCheckpoint(
        String tenantId,
        UUID sourceId,
        String streamName,
        String cursorValue,
        long revision
) {}
