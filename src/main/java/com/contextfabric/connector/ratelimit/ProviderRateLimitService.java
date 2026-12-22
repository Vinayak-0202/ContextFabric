package com.contextfabric.connector.ratelimit;

import java.time.Instant;

import com.contextfabric.connector.connection.ConnectionContext;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional(propagation = Propagation.REQUIRES_NEW)
public class ProviderRateLimitService implements ProviderRateLimiter {

    private final ProviderRateLimitRepository limits;

    public ProviderRateLimitService(ProviderRateLimitRepository limits) {
        this.limits = limits;
    }

    @Override
    public RateLimitDecision acquire(ConnectionContext connection) {
        var limit = limits.lock(connection);
        Instant now = limits.databaseTime();
        var bucket = limit.bucket().refill(now);
        var decision = bucket.decide(now, limit.blockedUntil());
        limits.save(connection, decision.allowed() ? bucket.consume() : bucket);
        return decision;
    }

    @Override
    public RateLimitDecision recordProviderLimit(ConnectionContext connection, String retryAfter) {
        var limit = limits.lock(connection);
        Instant now = limits.databaseTime();
        Instant until = limits.extendCooldown(connection, RetryAfterParser.blockedUntil(retryAfter, now));
        return limit.bucket().refill(now).decide(now, until);
    }
}
