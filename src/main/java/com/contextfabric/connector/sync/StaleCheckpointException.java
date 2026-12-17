package com.contextfabric.connector.sync;

public class StaleCheckpointException extends RuntimeException {

    public StaleCheckpointException() {
        super("Another synchronization advanced this checkpoint");
    }
}
