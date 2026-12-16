package com.contextfabric.context;

import java.util.List;
import java.util.UUID;

import com.contextfabric.identity.CanonicalCustomerNotFoundException;
import com.contextfabric.identity.CustomerContextResponse;
import com.contextfabric.identity.IdentityRepository;
import com.contextfabric.order.Order;
import com.contextfabric.order.OrderRepository;
import com.contextfabric.ticket.SupportTicket;
import com.contextfabric.ticket.TicketRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ContextQueryService {

    private static final int PREVIEW_SIZE = 20;

    private final IdentityRepository identities;
    private final OrderRepository orders;
    private final TicketRepository tickets;

    public ContextQueryService(IdentityRepository identities, OrderRepository orders, TicketRepository tickets) {
        this.identities = identities;
        this.orders = orders;
        this.tickets = tickets;
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public UnifiedCustomerContextResponse getContext(String tenantId, UUID canonicalId) {
        CustomerContextResponse identityContext = identities.findContext(tenantId, canonicalId)
                .orElseThrow(CanonicalCustomerNotFoundException::new);
        List<Order> orderRows = orders.findRecentByCanonicalCustomer(tenantId, canonicalId, PREVIEW_SIZE + 1);
        List<SupportTicket> ticketRows = tickets.findRecentByCanonicalCustomer(tenantId, canonicalId, PREVIEW_SIZE + 1);

        return new UnifiedCustomerContextResponse(canonicalId, tenantId, identityContext.identities(),
                orderRows.subList(0, Math.min(orderRows.size(), PREVIEW_SIZE)), orderRows.size() > PREVIEW_SIZE,
                ticketRows.subList(0, Math.min(ticketRows.size(), PREVIEW_SIZE)), ticketRows.size() > PREVIEW_SIZE);
    }
}
