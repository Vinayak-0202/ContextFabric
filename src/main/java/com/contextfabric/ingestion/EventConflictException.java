package com.contextfabric.ingestion;

public class EventConflictException extends RuntimeException {

    public EventConflictException() {
        super("An event with this external event ID already exists with a different type or payload");
    }
}
