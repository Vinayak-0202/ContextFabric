package com.contextfabric.ticket;

public record TicketSnapshot(
        String externalTicketId,
        String externalCustomerId,
        String subject,
        TicketPriority priority,
        TicketStatus status,
        long sourceVersion
) {}
