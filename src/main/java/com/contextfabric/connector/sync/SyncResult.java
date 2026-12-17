package com.contextfabric.connector.sync;

public record SyncResult(
        String stream,
        int fetched,
        int inserted,
        int duplicates,
        boolean hasMore,
        long checkpointRevision
) {}
