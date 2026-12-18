package com.contextfabric.connector.scheduling;

public class StaleSyncLeaseException extends RuntimeException {

    public StaleSyncLeaseException() {
        super("Connector sync lease expired or changed owner");
    }
}
