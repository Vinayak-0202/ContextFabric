package com.contextfabric.processing;

import com.contextfabric.customer.CustomerEventProcessor;
import com.contextfabric.order.OrderEventProcessor;
import com.contextfabric.ticket.TicketEventProcessor;
import org.springframework.stereotype.Component;

@Component
public class RoutingEventProcessor implements EventProcessor {

    private final CustomerEventProcessor customerProcessor;
    private final OrderEventProcessor orderProcessor;
    private final TicketEventProcessor ticketProcessor;

    public RoutingEventProcessor(CustomerEventProcessor customerProcessor, OrderEventProcessor orderProcessor,
                                 TicketEventProcessor ticketProcessor) {
        this.customerProcessor = customerProcessor;
        this.orderProcessor = orderProcessor;
        this.ticketProcessor = ticketProcessor;
    }

    @Override
    public void process(ClaimedEvent event) {
        switch (event.eventType()) {
            case "customer.created", "customer.updated" -> customerProcessor.process(event);
            case "order.created", "order.updated" -> orderProcessor.process(event);
            case "ticket.created", "ticket.updated" -> ticketProcessor.process(event);
            default -> throw new InvalidBusinessEventException("Unsupported event type");
        }
    }
}
