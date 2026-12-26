package com.contextfabric.reconciliation;

import java.util.List;
import java.util.Set;
import java.util.UUID;

import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.reconciliation.ReconciliationComparator.Comparison;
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

    ReconciliationRunRepository(JdbcClient jdbc, JdbcTemplate batch) {
        this.jdbc = jdbc;
        this.batch = batch;
    }

    ReconciliationRun create(ConnectorCheckpoint target, int pageSize, int maxPages) {
        return jdbc.sql("""
                INSERT INTO reconciliation_runs
                    (id, tenant_id, source_id, stream_name, target_cursor, target_checkpoint_revision, page_size, max_pages)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                RETURNING *
                """)
                .param(UUID.randomUUID()).param(target.tenantId()).param(target.sourceId()).param(target.streamName())
                .param(target.cursorValue()).param(target.revision()).param(pageSize).param(maxPages)
                .query(ReconciliationRun.class).single();
    }

    ReconciliationRun get(String tenantId, UUID sourceId, String streamName, UUID id) {
        return select(tenantId, sourceId, streamName, id, false);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public ReconciliationRun lock(ReconciliationRun run) {
        return select(run.tenantId(), run.sourceId(), run.streamName(), run.id(), true);
    }

    private ReconciliationRun select(String tenantId, UUID sourceId, String streamName, UUID id, boolean lock) {
        return jdbc.sql("""
                SELECT * FROM reconciliation_runs
                WHERE tenant_id = ? AND source_id = ? AND stream_name = ? AND id = ?
                """ + (lock ? "FOR UPDATE" : ""))
                .param(tenantId).param(sourceId).param(streamName).param(id)
                .query(ReconciliationRun.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Reconciliation run not found"));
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
        return jdbc.sql("""
                UPDATE reconciliation_runs
                SET next_scan_cursor = ?, run_revision = run_revision + 1, pages_processed = pages_processed + 1,
                    checked_count = checked_count + ?, matched_count = matched_count + ?,
                    missing_count = missing_count + ?, conflict_count = conflict_count + ?,
                    status = ?, reason = ?, updated_at = clock_timestamp(),
                    completed_at = CASE WHEN ? THEN clock_timestamp() END
                WHERE id = ? AND run_revision = ? AND status = 'RUNNING'
                RETURNING *
                """).param(cursor).param(comparison.events().size()).param(comparison.matched())
                .param(comparison.missing()).param(comparison.conflicts()).param(status.name()).param(reason)
                .param(status != ReconciliationRunStatus.RUNNING).param(run.id()).param(run.runRevision())
                .query(ReconciliationRun.class).single();
    }

    ReconciliationRun rejectPage(ReconciliationRun run, String reason) {
        return jdbc.sql("""
                UPDATE reconciliation_runs
                SET status = 'INCONCLUSIVE', reason = ?, run_revision = run_revision + 1,
                    updated_at = clock_timestamp(), completed_at = clock_timestamp()
                WHERE id = ? AND run_revision = ? AND status = 'RUNNING'
                RETURNING *
                """).param(reason).param(run.id()).param(run.runRevision()).query(ReconciliationRun.class).single();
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
