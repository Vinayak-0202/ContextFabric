package com.contextfabric.connector.ratelimit;

import java.time.Duration;
import java.time.Instant;

public record RateLimitDecision(Instant checkedAt, Instant eligibleAt) {

    public boolean allowed() {
        return !eligibleAt.isAfter(checkedAt);
    }

    public long retryAfterSeconds() {
        Duration wait = Duration.between(checkedAt, eligibleAt);
        return wait.getSeconds() + (wait.getNano() == 0 ? 0 : 1);
    }
}
