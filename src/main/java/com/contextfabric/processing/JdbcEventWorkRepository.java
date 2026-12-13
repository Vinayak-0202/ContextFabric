package com.contextfabric.processing;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@Repository
public class JdbcEventWorkRepository implements EventWorkRepository {

    private static final int LEASE_SECONDS = 30;

    private static final String FAILURE_TRANSITION = """
            SET status = CASE WHEN work.attempt_count < :maxAttempts THEN 'RETRY_WAIT' ELSE 'DEAD_LETTER' END,
                available_at = CASE WHEN work.attempt_count < :maxAttempts
                    THEN statement_timestamp() + (:backoffStepSeconds * work.attempt_count) * INTERVAL '1 second'
                    ELSE work.available_at END,
                lease_until = NULL,
                last_error_code = :errorCode
            """;

    private final JdbcClient jdbcClient;
    private final JsonMapper jsonMapper;

    public JdbcEventWorkRepository(JdbcClient jdbcClient, JsonMapper jsonMapper) {
        this.jdbcClient = jdbcClient;
        this.jsonMapper = jsonMapper;
    }

    @Override
    public Optional<ClaimedEvent> claimNext() {
        return jdbcClient.sql("""
                WITH candidate AS (
                    SELECT id FROM raw_events
                    WHERE status IN ('RECEIVED', 'RETRY_WAIT')
                      AND available_at <= statement_timestamp()
                      AND attempt_count < :maxAttempts
                    ORDER BY available_at, received_at, id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE raw_events AS work
                SET status = 'PROCESSING',
                    attempt_count = work.attempt_count + 1,
                    lease_until = clock_timestamp() + :leaseSeconds * INTERVAL '1 second'
                FROM candidate
                WHERE work.id = candidate.id
                RETURNING work.id, work.tenant_id, work.source_id, work.event_type,
                          work.payload, work.attempt_count, work.lease_until
                """)
                .param("maxAttempts", RetryPolicy.MAX_ATTEMPTS)
                .param("leaseSeconds", LEASE_SECONDS)
                .query((row, rowNum) -> new ClaimedEvent(
                        row.getObject("id", UUID.class),
                        row.getString("tenant_id"),
                        row.getObject("source_id", UUID.class),
                        row.getString("event_type"),
                        jsonMapper.readValue(row.getString("payload"), ObjectNode.class),
                        row.getInt("attempt_count"),
                        row.getObject("lease_until", OffsetDateTime.class).toInstant()
                ))
                .optional();
    }

    @Override
    public boolean markCompleted(UUID eventId, int attemptNumber) {
        return jdbcClient.sql("""
                UPDATE raw_events
                SET status = 'COMPLETED',
                    completed_at = clock_timestamp(),
                    lease_until = NULL,
                    last_error_code = NULL
                WHERE id = :eventId
                  AND status = 'PROCESSING'
                  AND attempt_count = :attemptNumber
                  AND lease_until > clock_timestamp()
                """)
                .param("eventId", eventId)
                .param("attemptNumber", attemptNumber)
                .update() == 1;
    }

    @Override
    public boolean markFailed(UUID eventId, int attemptNumber, String errorCode) {
        if (!PROCESSING_FAILED.equals(errorCode) && !LEASE_EXPIRED.equals(errorCode)) {
            throw new IllegalArgumentException("Unsupported event processing error code");
        }
        return failureStatement("UPDATE raw_events AS work\n" + FAILURE_TRANSITION + """
                WHERE work.id = :eventId
                  AND work.status = 'PROCESSING'
                  AND work.attempt_count = :attemptNumber
                  AND work.lease_until > clock_timestamp()
                """, errorCode)
                .param("eventId", eventId)
                .param("attemptNumber", attemptNumber)
                .update() == 1;
    }

    @Override
    public int recoverExpiredClaims(int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("Recovery batch size must be positive");
        }
        return failureStatement("""
                WITH expired AS (
                    SELECT id FROM raw_events
                    WHERE status = 'PROCESSING' AND lease_until <= statement_timestamp()
                    ORDER BY lease_until, id
                    LIMIT :batchSize
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE raw_events AS work
                """ + FAILURE_TRANSITION + """
                FROM expired
                WHERE work.id = expired.id
                """, LEASE_EXPIRED)
                .param("batchSize", batchSize)
                .update();
    }

    private JdbcClient.StatementSpec failureStatement(String sql, String errorCode) {
        return jdbcClient.sql(sql)
                .param("maxAttempts", RetryPolicy.MAX_ATTEMPTS)
                .param("backoffStepSeconds", RetryPolicy.BACKOFF_STEP_SECONDS)
                .param("errorCode", errorCode);
    }
}
