package com.contextfabric.identity;

import java.time.OffsetDateTime;
import java.util.UUID;

public record CustomerIdentityMapping(
        String tenantId,
        UUID sourceCustomerId,
        UUID canonicalCustomerId,
        String evidenceType,
        String evidenceRef,
        OffsetDateTime linkedAt
) {}
