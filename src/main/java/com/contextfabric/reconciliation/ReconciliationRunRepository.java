package com.contextfabric.reconciliation;

import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.reconciliation.ReconciliationComparator.Comparison;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Repository
class ReconciliationRunRepository {

    private final JdbcClient jdbc;
    private final JdbcTemplate batch;
    private final int leaseSeconds;
    private final int continuationDelayMs;

    ReconciliationRunRepository(JdbcClient jdbc, JdbcTemplate batch,
            @Value("${contextfabric.reconciliation.scheduling.lease-seconds}") int leaseSeconds,
            @Value("${contextfabric.reconciliation.scheduling.continuation-delay-ms}") int continuationDelayMs) {
        if (leaseSeconds <= 0 || continuationDelayMs < 0) {
            throw new IllegalArgumentException("Require a positive lease and a nonnegative continuation delay");
        }
        this.jdbc = jdbc;
        this.batch = batch;
        this.leaseSeconds = leaseSeconds;
        this.continuationDelayMs = continuationDelayMs;
    }

    ReconciliationRun create(ConnectorCheckpoint target, int pageSize, int maxPages,
                             ReconciliationExecutionMode mode) {
        return jdbc.sql("""
                INSERT INTO reconciliation_runs
                    (id, tenant_id, source_id, stream_name, target_cursor, target_checkpoint_revision,
                     page_size, max_pages, execution_mode, next_attempt_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CASE WHEN ? THEN clock_timestamp() END)
                ON CONFLICT (tenant_id, source_id, stream_name)
                    WHERE execution_mode = 'AUTOMATIC' AND status = 'RUNNING' DO NOTHING
                RETURNING *
                """)
                .param(UUID.randomUUID()).param(target.tenantId()).param(target.sourceId()).param(target.streamName())
                .param(target.cursorValue()).param(target.revision()).param(pageSize).param(maxPages)
                .param(mode.name()).param(mode == ReconciliationExecutionMode.AUTOMATIC)
                .query(ReconciliationRun.class).optional().orElseThrow(() ->
                        new ResponseStatusException(HttpStatus.CONFLICT, "An automatic run is already active"));
    }

    // The returned snapshot carries the fresh lease token. This transaction ends before provider I/O.
    @Transactional
    public Optional<ReconciliationRun> claimNext() {
        return jdbc.sql("""
                WITH candidate AS (
                    SELECT id FROM reconciliation_runs
                    WHERE execution_mode = 'AUTOMATIC' AND status = 'RUNNING'
                      AND next_attempt_at <= statement_timestamp()
                      AND (lease_until IS NULL OR lease_until <= statement_timestamp())
                    ORDER BY next_attempt_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE reconciliation_runs r
                SET lease_token = ?, lease_until = clock_timestamp() + ? * INTERVAL '1 second',
                    updated_at = clock_timestamp()
                FROM candidate c WHERE r.id = c.id
                RETURNING r.*
                """).param(UUID.randomUUID()).param(leaseSeconds).query(ReconciliationRun.class).optional();
    }

    ReconciliationRun get(String tenantId, UUID sourceId, String streamName, UUID id) {
        return jdbc.sql("""
                SELECT * FROM reconciliation_runs
                WHERE tenant_id = ? AND source_id = ? AND stream_name = ? AND id = ?
                """)
                .param(tenantId).param(sourceId).param(streamName).param(id)
                .query(ReconciliationRun.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Reconciliation run not found"));
    }

    // Repeat this predicate at the last write. A lock protects the row, not the passage of time.
    private static final String OWNED = """
            WHERE id = :id AND tenant_id = :tenant AND source_id = :source AND stream_name = :stream
              AND status = 'RUNNING' AND execution_mode = :mode AND run_revision = :revision
              AND next_scan_cursor IS NOT DISTINCT FROM :cursor
              AND (execution_mode = 'MANUAL' OR (lease_token = :token AND lease_until > clock_timestamp()))
            """;

    private JdbcClient.StatementSpec owned(String sql, ReconciliationRun expected) {
        return jdbc.sql(sql).param("id", expected.id()).param("tenant", expected.tenantId())
                .param("source", expected.sourceId()).param("stream", expected.streamName())
                .param("mode", expected.executionMode().name()).param("revision", expected.runRevision())
                .param("cursor", expected.nextScanCursor()).param("token", expected.leaseToken());
    }

    private RuntimeException stale(ReconciliationRun expected) {
        return expected.automatic() ? new StaleReconciliationLeaseException()
                : new ResponseStatusException(HttpStatus.CONFLICT, "Run is closed or its position changed");
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public ReconciliationRun lock(ReconciliationRun expected) {
        // Materialize the row first so a lock wait cannot precede the expiry check unnoticed.
        return owned("""
                WITH locked AS MATERIALIZED (
                    SELECT * FROM reconciliation_runs
                    WHERE id = :id AND tenant_id = :tenant AND source_id = :source AND stream_name = :stream
                    FOR UPDATE
                )
                SELECT * FROM locked
                """ + OWNED, expected)
                .query(ReconciliationRun.class).optional().orElseThrow(() -> stale(expected));
    }

    @Transactional
    public void recordFailure(ReconciliationRun claim, ReconciliationRetryPolicy.Decision decision) {
        // Acquire the lock before evaluating the final clock fence, even if another transaction delayed us.
        lock(claim);
        int changed = owned("""
                UPDATE reconciliation_runs
                SET lease_token = NULL, lease_until = NULL, updated_at = clock_timestamp(),
                    last_error_code = :error, consecutive_failures = :failures,
                    run_revision = run_revision + CASE WHEN :terminal THEN 1 ELSE 0 END,
                    status = CASE WHEN :terminal THEN 'FAILED' ELSE 'RUNNING' END,
                    reason = :reason, completed_at = CASE WHEN :terminal THEN clock_timestamp() END,
                    next_attempt_at = CASE WHEN NOT :terminal THEN
                        GREATEST(clock_timestamp() + :delay * INTERVAL '1 second', :deadline) END
                """ + OWNED, claim)
                .param("error", decision.code()).param("failures", decision.failures())
                .param("terminal", decision.reason() != null).param("reason", decision.reason())
                .param("delay", decision.delaySeconds())
                .param("deadline", decision.deadline() == null ? null : decision.deadline().atOffset(ZoneOffset.UTC))
                .update();
        if (changed != 1) {
            throw new StaleReconciliationLeaseException();
        }
    }

    // Child lookups use the globally unique ID from a scope-checked run.
    boolean requestedBefore(UUID runId, String cursor) {
        return jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM reconciliation_scan_pages WHERE run_id = ? AND request_cursor = ?)
                """).param(runId).param(cursor).query(Boolean.class).single();
    }

    boolean observedBefore(UUID runId, Set<String> ids) {
        return !ids.isEmpty() && jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM reconciliation_run_events
                               WHERE run_id = :run AND external_event_id IN (:ids))
                """).param("run", runId).param("ids", ids).query(Boolean.class).single();
    }

    void savePage(ReconciliationRun run, String nextCursor, Comparison comparison) {
        int page = run.pagesProcessed() + 1;
        jdbc.sql("""
                INSERT INTO reconciliation_scan_pages
                    (run_id, page_no, request_cursor, next_cursor, checked_count, matched_count, missing_count, conflict_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """).param(run.id()).param(page).param(run.nextScanCursor()).param(nextCursor)
                .param(comparison.events().size()).param(comparison.matched()).param(comparison.missing())
                .param(comparison.conflicts()).update();

        if (!comparison.events().isEmpty()) {
            batch.batchUpdate("""
                    INSERT INTO reconciliation_run_events (run_id, page_no, external_event_id, outcome)
                    VALUES (?, ?, ?, ?)
                    """, comparison.events(), comparison.events().size(), (statement, event) -> {
                statement.setObject(1, run.id());
                statement.setInt(2, page);
                statement.setString(3, event.externalEventId());
                statement.setString(4, event.outcome().name());
            });
        }
    }

    ReconciliationRun advance(ReconciliationRun run, String cursor, Comparison comparison,
                              ReconciliationRunStatus status, String reason) {
        return owned("""
                UPDATE reconciliation_runs
                SET next_scan_cursor = :next, run_revision = run_revision + 1, pages_processed = pages_processed + 1,
                    checked_count = checked_count + :checked, matched_count = matched_count + :matched,
                    missing_count = missing_count + :missing, conflict_count = conflict_count + :conflicts,
                    status = :status, reason = :reason, updated_at = clock_timestamp(),
                    completed_at = CASE WHEN :terminal THEN clock_timestamp() END,
                    lease_token = NULL, lease_until = NULL, consecutive_failures = 0, last_error_code = NULL,
                    next_attempt_at = CASE WHEN execution_mode = 'AUTOMATIC' AND NOT :terminal
                        THEN clock_timestamp() + :delay * INTERVAL '1 millisecond' END
                """ + OWNED + " RETURNING *", run)
                .param("next", cursor).param("checked", comparison.events().size()).param("matched", comparison.matched())
                .param("missing", comparison.missing()).param("conflicts", comparison.conflicts())
                .param("status", status.name()).param("reason", reason).param("delay", continuationDelayMs)
                .param("terminal", status != ReconciliationRunStatus.RUNNING)
                .query(ReconciliationRun.class).optional().orElseThrow(() -> stale(run));
    }

    ReconciliationRun rejectPage(ReconciliationRun run, String reason) {
        return owned("""
                UPDATE reconciliation_runs
                SET status = 'INCONCLUSIVE', reason = :reason, run_revision = run_revision + 1,
                    lease_token = NULL, lease_until = NULL, next_attempt_at = NULL,
                    updated_at = clock_timestamp(), completed_at = clock_timestamp()
                """ + OWNED + " RETURNING *", run).param("reason", reason)
                .query(ReconciliationRun.class).optional().orElseThrow(() -> stale(run));
    }

    List<ReconciliationDiscrepancies.Item> discrepancies(UUID runId, String after, int limit) {
        return jdbc.sql("""
                SELECT external_event_id, outcome, page_no AS page_number
                FROM reconciliation_run_events
                WHERE run_id = ? AND outcome <> 'MATCHED' AND external_event_id > ?
                ORDER BY external_event_id LIMIT ?
                """).param(runId).param(after).param(limit).query(ReconciliationDiscrepancies.Item.class).list();
    }
}
