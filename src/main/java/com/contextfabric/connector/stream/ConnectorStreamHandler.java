package com.contextfabric.connector.stream;

import com.contextfabric.connector.connection.ConnectionContext;

public interface ConnectorStreamHandler {

    String providerCode();

    String streamName();

    FetchedPage fetch(ConnectionContext connection, String cursor);
}
