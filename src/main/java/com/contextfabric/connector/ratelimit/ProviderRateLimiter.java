package com.contextfabric.connector.ratelimit;

import com.contextfabric.connector.connection.ConnectionContext;

public interface ProviderRateLimiter {

    RateLimitDecision acquire(ConnectionContext connection);

    RateLimitDecision recordProviderLimit(ConnectionContext connection, String retryAfter);
}
