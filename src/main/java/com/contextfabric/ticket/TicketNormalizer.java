package com.contextfabric.ticket;

import org.springframework.stereotype.Component;
import tools.jackson.databind.node.ObjectNode;

import static com.contextfabric.processing.SnapshotFields.requiredEnum;
import static com.contextfabric.processing.SnapshotFields.requiredString;
import static com.contextfabric.processing.SnapshotFields.requiredVersion;

@Component
public class TicketNormalizer {

    public TicketSnapshot normalize(ObjectNode payload) {
        String ticketId = requiredString(payload, "ticketId", 200);
        String customerId = requiredString(payload, "customerId", 200);
        String subject = requiredString(payload, "subject", 300);
        TicketPriority priority = requiredEnum(payload, "priority", 20, TicketPriority.class);
        TicketStatus status = requiredEnum(payload, "status", 30, TicketStatus.class);
        return new TicketSnapshot(ticketId, customerId, subject, priority, status, requiredVersion(payload));
    }
}
