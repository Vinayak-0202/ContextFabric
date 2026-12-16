package com.contextfabric.order;

import com.contextfabric.processing.ClaimedEvent;
import org.springframework.stereotype.Component;

@Component
public class OrderEventProcessor {

    private final OrderNormalizer normalizer;
    private final OrderRepository repository;

    public OrderEventProcessor(OrderNormalizer normalizer, OrderRepository repository) {
        this.normalizer = normalizer;
        this.repository = repository;
    }

    public void process(ClaimedEvent event) {
        OrderSnapshot snapshot = normalizer.normalize(event.payload());
        repository.applySnapshot(event.tenantId(), event.sourceId(), event.id(), snapshot);
    }
}
