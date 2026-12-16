package com.contextfabric.identity;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public record CustomerContextResponse(UUID canonicalCustomerId, String tenantId, List<LinkedIdentity> identities) {

    public CustomerContextResponse {
        identities = List.copyOf(identities);
    }

    public record LinkedIdentity(
            UUID sourceCustomerId,
            UUID sourceId,
            String externalCustomerId,
            String name,
            String email,
            long sourceVersion,
            UUID lastEventId,
            OffsetDateTime updatedAt,
            OffsetDateTime linkedAt
    ) {}
}
