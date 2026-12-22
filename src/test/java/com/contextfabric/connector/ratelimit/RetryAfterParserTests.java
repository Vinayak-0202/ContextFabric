package com.contextfabric.connector.ratelimit;

import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class RetryAfterParserTests {

    private static final Instant NOW = Instant.parse("2026-12-22T12:00:00.250Z");

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "n/a", "-1", "5.5", "9999999999999999999999", "9223372036854775807"})
    void invalidHintsUseOneMinute(String value) {
        assertThat(RetryAfterParser.blockedUntil(value, NOW)).isEqualTo(NOW.plusSeconds(60));
    }

    @Test
    void honorsSecondsOrAbsoluteDateAndEnforcesMinimum() {
        assertThat(RetryAfterParser.blockedUntil(" 123 ", NOW)).isEqualTo(NOW.plusSeconds(123));
        assertThat(RetryAfterParser.blockedUntil("Tue, 22 Dec 2026 12:01:30 GMT", NOW))
                .isEqualTo(Instant.parse("2026-12-22T12:01:30Z"));
        assertThat(RetryAfterParser.blockedUntil("0", NOW)).isEqualTo(NOW.plusSeconds(5));
        assertThat(RetryAfterParser.blockedUntil("Tue, 22 Dec 2026 11:00:00 GMT", NOW))
                .isEqualTo(NOW.plusSeconds(5));
    }
}
