package com.contextfabric.connector.ratelimit;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

record TokenBucket(int capacity, BigDecimal refillPerSecond, BigDecimal tokens, Instant lastRefillAt) {

    TokenBucket refill(Instant now) {
        // Preserve the high-water mark if the database clock moves backwards.
        if (!now.isAfter(lastRefillAt)) {
            return this;
        }
        Duration elapsed = Duration.between(lastRefillAt, now);
        BigDecimal seconds = BigDecimal.valueOf(elapsed.getSeconds()).add(BigDecimal.valueOf(elapsed.getNano(), 9));
        BigDecimal available = tokens.add(seconds.multiply(refillPerSecond)).min(BigDecimal.valueOf(capacity));
        return new TokenBucket(capacity, refillPerSecond, available, now);
    }

    RateLimitDecision decide(Instant now, Instant blockedUntil) {
        Instant eligibleAt = now;
        if (tokens.compareTo(BigDecimal.ONE) < 0) {
            // Round up to PostgreSQL timestamp precision so the job never wakes early.
            long micros = BigDecimal.ONE.subtract(tokens).movePointRight(6)
                    .divide(refillPerSecond, 0, RoundingMode.CEILING).longValueExact();
            eligibleAt = lastRefillAt.plus(micros, ChronoUnit.MICROS);
        }
        if (blockedUntil != null && blockedUntil.isAfter(eligibleAt)) {
            eligibleAt = blockedUntil;
        }
        return new RateLimitDecision(now, eligibleAt);
    }

    TokenBucket consume() {
        return new TokenBucket(capacity, refillPerSecond, tokens.subtract(BigDecimal.ONE), lastRefillAt);
    }
}
