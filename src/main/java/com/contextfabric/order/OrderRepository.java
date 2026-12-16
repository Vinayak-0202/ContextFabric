package com.contextfabric.order;

import java.util.List;
import java.util.UUID;

public interface OrderRepository {

    /** Applies a snapshot within the caller's processing transaction. */
    void applySnapshot(String tenantId, UUID sourceId, UUID eventId, OrderSnapshot snapshot);

    List<Order> findRecentByCanonicalCustomer(String tenantId, UUID canonicalId, int limit);
}
