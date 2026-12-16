package com.contextfabric.customer;

import java.util.Optional;
import java.util.UUID;

public interface CustomerRepository {

    void applySnapshot(String tenantId, UUID sourceId, UUID eventId, CustomerSnapshot snapshot);

    Optional<Customer> findById(String tenantId, UUID sourceId, UUID customerId);

    /** Locks a source customer for the duration of the caller's write transaction. */
    boolean lockByTenantAndId(String tenantId, UUID customerId);
}
