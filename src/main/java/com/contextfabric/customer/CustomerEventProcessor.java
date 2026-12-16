package com.contextfabric.customer;

import com.contextfabric.processing.ClaimedEvent;
import org.springframework.stereotype.Component;

@Component
public class CustomerEventProcessor {

    private final CustomerNormalizer normalizer;
    private final CustomerRepository repository;

    public CustomerEventProcessor(CustomerNormalizer normalizer, CustomerRepository repository) {
        this.normalizer = normalizer;
        this.repository = repository;
    }

    public void process(ClaimedEvent event) {
        if (!"customer.created".equals(event.eventType()) && !"customer.updated".equals(event.eventType())) {
            throw new InvalidCustomerEventException("Unsupported event type for customer processing");
        }

        CustomerSnapshot snapshot = normalizer.normalize(event.payload());
        repository.applySnapshot(event.tenantId(), event.sourceId(), event.id(), snapshot);
    }
}
