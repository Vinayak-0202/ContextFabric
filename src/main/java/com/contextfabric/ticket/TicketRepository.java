package com.contextfabric.ticket;

import java.util.List;
import java.util.UUID;

public interface TicketRepository {

    /** Applies a snapshot within the caller's processing transaction. */
    void applySnapshot(String tenantId, UUID sourceId, UUID eventId, TicketSnapshot snapshot);

    List<SupportTicket> findRecentByCanonicalCustomer(String tenantId, UUID canonicalId, int limit);
}
