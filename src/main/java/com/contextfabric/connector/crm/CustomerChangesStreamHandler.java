package com.contextfabric.connector.crm;

import com.contextfabric.connector.connection.ConnectionContext;
import com.contextfabric.connector.provider.ProviderAccountDirectory;
import com.contextfabric.connector.stream.ConnectorStreamHandler;
import com.contextfabric.connector.stream.FetchedPage;
import org.springframework.stereotype.Component;

@Component
public class CustomerChangesStreamHandler implements ConnectorStreamHandler {

    public static final String STREAM_NAME = "customer-changes";

    private final CrmHttpClient client;
    private final CrmEventAdapter adapter;

    public CustomerChangesStreamHandler(CrmHttpClient client, CrmEventAdapter adapter) {
        this.client = client;
        this.adapter = adapter;
    }

    @Override
    public String providerCode() {
        return ProviderAccountDirectory.PROVIDER;
    }

    @Override
    public String streamName() {
        return STREAM_NAME;
    }

    @Override
    public FetchedPage fetch(ConnectionContext connection, String cursor) {
        return adapt(client.fetchCustomers(connection, cursor));
    }

    public FetchedPage fetchHistory(ConnectionContext connection, String cursor, int pageSize) {
        return adapt(client.fetchCustomerHistory(connection, cursor, pageSize));
    }

    private FetchedPage adapt(CrmChangePage page) {
        var events = page.items().stream().map(CrmChange::fromJson).map(adapter::adapt).toList();
        return new FetchedPage(events, page.nextCursor(), page.hasMore());
    }
}
