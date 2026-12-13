package com.contextfabric.ingestion;

public class EventNotFoundException extends RuntimeException {

    public EventNotFoundException() {
        super("Event not found for this tenant and source");
    }
}
