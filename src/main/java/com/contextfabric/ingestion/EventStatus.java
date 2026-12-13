package com.contextfabric.ingestion;

public enum EventStatus {
    RECEIVED,
    PROCESSING,
    RETRY_WAIT,
    COMPLETED,
    DEAD_LETTER
}
