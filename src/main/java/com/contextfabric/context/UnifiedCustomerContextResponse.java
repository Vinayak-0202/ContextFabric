package com.contextfabric.context;

import java.util.List;
import java.util.UUID;

import com.contextfabric.identity.CustomerContextResponse.LinkedIdentity;
import com.contextfabric.order.Order;
import com.contextfabric.ticket.SupportTicket;

public record UnifiedCustomerContextResponse(
        UUID canonicalCustomerId,
        String tenantId,
        List<LinkedIdentity> identities,
        List<Order> orders,
        boolean ordersHasMore,
        List<SupportTicket> tickets,
        boolean ticketsHasMore
) {
    public UnifiedCustomerContextResponse {
        identities = List.copyOf(identities);
        orders = List.copyOf(orders);
        tickets = List.copyOf(tickets);
    }
}
