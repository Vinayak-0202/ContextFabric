package com.contextfabric.ticket;

import java.time.OffsetDateTime;
import java.util.UUID;

public record SupportTicket(
        UUID id,
        UUID sourceId,
        String externalTicketId,
        String externalCustomerId,
        String subject,
        TicketPriority priority,
        TicketStatus status,
        long sourceVersion,
        UUID lastEventId,
        OffsetDateTime updatedAt
) {}
