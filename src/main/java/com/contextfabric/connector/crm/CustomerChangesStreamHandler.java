package com.contextfabric.connector.crm;

import com.contextfabric.connector.stream.ConnectorStreamHandler;
import com.contextfabric.connector.stream.FetchedPage;
import org.springframework.stereotype.Component;

@Component
public class CustomerChangesStreamHandler implements ConnectorStreamHandler {

    private final CrmHttpClient client;
    private final CrmEventAdapter adapter;

    public CustomerChangesStreamHandler(CrmHttpClient client, CrmEventAdapter adapter) {
        this.client = client;
        this.adapter = adapter;
    }

    @Override
    public String streamName() {
        return "customer-changes";
    }

    @Override
    public FetchedPage fetch(String cursor) {
        var page = client.fetchCustomers(cursor);
        var events = page.items().stream().map(CrmChange::fromJson).map(adapter::adapt).toList();
        return new FetchedPage(events, page.nextCursor(), page.hasMore());
    }
}
