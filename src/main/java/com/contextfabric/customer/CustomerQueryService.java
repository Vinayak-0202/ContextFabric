package com.contextfabric.customer;

import java.util.UUID;

import org.springframework.stereotype.Service;

@Service
public class CustomerQueryService {

    private final CustomerRepository repository;

    public CustomerQueryService(CustomerRepository repository) {
        this.repository = repository;
    }

    public Customer get(String tenantId, UUID sourceId, UUID customerId) {
        return repository.findById(tenantId, sourceId, customerId).orElseThrow(CustomerNotFoundException::new);
    }
}
