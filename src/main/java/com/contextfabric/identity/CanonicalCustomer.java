package com.contextfabric.identity;

import java.time.OffsetDateTime;
import java.util.UUID;

public record CanonicalCustomer(UUID id, String tenantId, OffsetDateTime createdAt) {}
