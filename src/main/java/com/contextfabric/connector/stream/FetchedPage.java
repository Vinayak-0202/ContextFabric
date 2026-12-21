package com.contextfabric.connector.stream;

import java.util.List;

import com.contextfabric.ingestion.IngestEventRequest;

public record FetchedPage(List<IngestEventRequest> events, String nextCursor, boolean hasMore) {

    public FetchedPage {
        events = List.copyOf(events);
    }
}
