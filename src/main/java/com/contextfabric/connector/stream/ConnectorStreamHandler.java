package com.contextfabric.connector.stream;

public interface ConnectorStreamHandler {

    String streamName();

    FetchedPage fetch(String cursor);
}
