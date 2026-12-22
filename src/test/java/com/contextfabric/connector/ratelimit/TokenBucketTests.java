package com.contextfabric.connector.ratelimit;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TokenBucketTests {

    private static final Instant START = Instant.parse("2026-12-22T12:00:00Z");

    @Test
    void preservesFractionalTokensAndStopsAtCapacity() {
        var bucket = new TokenBucket(3, new BigDecimal("0.4"), BigDecimal.ZERO, START);
        var partial = bucket.refill(START.plusMillis(750));
        assertThat(partial.tokens()).isEqualByComparingTo("0.3");
        var denied = partial.decide(START.plusMillis(750), null);
        assertThat(denied.allowed()).isFalse();
        assertThat(denied.eligibleAt()).isEqualTo(START.plusMillis(2500));
        assertThat(denied.retryAfterSeconds()).isEqualTo(2);
        var ready = partial.refill(denied.eligibleAt());
        assertThat(ready.decide(denied.eligibleAt(), null).allowed()).isTrue();
        assertThat(ready.consume().tokens()).isEqualByComparingTo("0");
        assertThat(ready.refill(START.plusSeconds(100)).tokens()).isEqualByComparingTo("3");
    }

    @Test
    void ignoresBackwardClockAndRoundsEligibilityUpToDatabasePrecision() {
        var bucket = new TokenBucket(1, BigDecimal.valueOf(3), BigDecimal.ZERO, START);
        var earlier = START.minusSeconds(5);
        var unchanged = bucket.refill(earlier);
        assertThat(unchanged).isEqualTo(bucket);
        var wait = unchanged.decide(earlier, null);
        assertThat(wait.eligibleAt()).isEqualTo(START.plus(333334, ChronoUnit.MICROS));
        assertThat(wait.retryAfterSeconds()).isEqualTo(6);
        assertThat(unchanged.refill(START).tokens()).isEqualByComparingTo("0");
    }

    @Test
    void requiresBothATokenAndAnExpiredCooldown() {
        var bucket = new TokenBucket(2, new BigDecimal("0.1"), BigDecimal.ZERO, START);
        assertThat(bucket.decide(START, START.plusSeconds(5)).retryAfterSeconds()).isEqualTo(10);
        var full = bucket.refill(START.plusSeconds(20));
        var until = START.plusSeconds(30);
        assertThat(full.decide(START.plusSeconds(20), until).eligibleAt()).isEqualTo(until);
        assertThat(full.decide(until, until).allowed()).isTrue();
    }
}
