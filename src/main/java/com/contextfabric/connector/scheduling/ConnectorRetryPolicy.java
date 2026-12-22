package com.contextfabric.connector.scheduling;

import java.time.Clock;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.ingestion.EventConflictException;
import org.springframework.stereotype.Component;

@Component
public class ConnectorRetryPolicy {

    private final Clock clock;

    public ConnectorRetryPolicy(Clock clock) {
        this.clock = clock;
    }

    public record Decision(String errorCode, int delaySeconds, boolean countFailure, boolean pause) {
    }

    public Decision decide(RuntimeException failure, int previousFailures) {
        if (failure instanceof ConnectorAccessException access) {
            return new Decision(access.errorCode(), 0, true, true);
        }
        if (failure instanceof StaleCheckpointException) {
            return new Decision("STALE_CHECKPOINT", 1, false, false);
        }
        if (failure instanceof EventConflictException) {
            return new Decision("EVENT_CONFLICT", 0, true, true);
        }
        if (failure instanceof CrmException crm) {
            int delay = Math.min(60, 5 << Math.min(previousFailures, 4));
            return switch (crm.getStatusCode().value()) {
                case 429 -> new Decision("CRM_RATE_LIMITED", retryAfterSeconds(crm.retryAfter()), true, false);
                case 503 -> new Decision("CRM_UNAVAILABLE", delay, true, false);
                case 504 -> new Decision("CRM_TIMEOUT", delay, true, false);
                default -> new Decision("CRM_ERROR", delay, true, false);
            };
        }
        throw failure;
    }

    private int retryAfterSeconds(String value) {
        if (value == null) {
            return 60;
        }
        try {
            if (value.matches("[0-9]+")) {
                return Integer.parseInt(value);
            }
            var until = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME);
            long seconds = until.toEpochSecond() - clock.instant().getEpochSecond();
            return seconds > 0 ? Math.toIntExact(seconds) : 60;
        } catch (DateTimeParseException | NumberFormatException | ArithmeticException invalid) {
            return 60;
        }
    }
}
