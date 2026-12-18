package com.contextfabric.connector.sync;

import java.util.List;

import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.ingestion.IngestEventRequest;

public record SyncPage(ConnectorCheckpoint checkpoint, List<IngestEventRequest> events,
                       String nextCursor, boolean hasMore) {
}
