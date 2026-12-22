package com.contextfabric.connector.connection;

import java.util.UUID;

public record ConnectionContext(
        String tenantId,
        UUID sourceId,
        String providerCode,
        String providerAccountId,
        String credentialRef
) {}
