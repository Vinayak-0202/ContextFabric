package com.contextfabric.connector.ratelimit;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

final class RetryAfterParser {

    private RetryAfterParser() {}

    static Instant blockedUntil(String header, Instant now) {
        if (header == null || header.isBlank()) {
            return now.plusSeconds(60);
        }
        String value = header.strip();
        try {
            Instant requested;
            if (value.matches("[0-9]+")) {
                requested = now.plusSeconds(Long.parseLong(value));
                // Reject delays outside PostgreSQL's finite timestamptz range.
                if (requested.getEpochSecond() >= 9_224_318_016_000L) {
                    return now.plusSeconds(60);
                }
            } else {
                requested = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            }
            Instant minimum = now.plusSeconds(5);
            return requested.isAfter(minimum) ? requested : minimum;
        } catch (NumberFormatException | DateTimeException | ArithmeticException invalid) {
            return now.plusSeconds(60);
        }
    }
}
