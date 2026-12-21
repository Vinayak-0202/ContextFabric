package com.contextfabric.connector.order;

import com.contextfabric.connector.crm.CrmHttpClient;
import com.contextfabric.connector.stream.ConnectorStreamHandler;
import com.contextfabric.connector.stream.FetchedPage;
import org.springframework.stereotype.Component;

@Component
public class OrderChangesStreamHandler implements ConnectorStreamHandler {

    private final CrmHttpClient client;
    private final OrderEventAdapter adapter;

    public OrderChangesStreamHandler(CrmHttpClient client, OrderEventAdapter adapter) {
        this.client = client;
        this.adapter = adapter;
    }

    @Override
    public String streamName() {
        return "order-changes";
    }

    @Override
    public FetchedPage fetch(String cursor) {
        var page = client.fetchOrders(cursor);
        var events = page.items().stream().map(OrderChange::fromJson).map(adapter::adapt).toList();
        return new FetchedPage(events, page.nextCursor(), page.hasMore());
    }
}
