package com.contextfabric.ticket;

import com.contextfabric.processing.ClaimedEvent;
import org.springframework.stereotype.Component;

@Component
public class TicketEventProcessor {

    private final TicketNormalizer normalizer;
    private final TicketRepository repository;

    public TicketEventProcessor(TicketNormalizer normalizer, TicketRepository repository) {
        this.normalizer = normalizer;
        this.repository = repository;
    }

    public void process(ClaimedEvent event) {
        TicketSnapshot snapshot = normalizer.normalize(event.payload());
        repository.applySnapshot(event.tenantId(), event.sourceId(), event.id(), snapshot);
    }
}
