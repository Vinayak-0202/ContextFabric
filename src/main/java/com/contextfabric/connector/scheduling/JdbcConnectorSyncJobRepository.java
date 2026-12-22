package com.contextfabric.connector.scheduling;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcConnectorSyncJobRepository implements ConnectorSyncJobRepository {

    private static final String SCHEDULE_COLUMNS = """
            tenant_id, source_id, stream_name, enabled, interval_seconds, next_run_at,
            last_success_at, consecutive_failures, last_error_code
            """;
    private static final String OWNED = """
            WHERE tenant_id = :tenantId AND source_id = :sourceId AND stream_name = :streamName
              AND lease_token = :leaseToken AND lease_until > clock_timestamp()
            """;

    private final JdbcClient jdbc;
    private final ConnectorStreamRegistry streams;

    public JdbcConnectorSyncJobRepository(JdbcClient jdbc, ConnectorStreamRegistry streams) {
        this.jdbc = jdbc;
        this.streams = streams;
    }

    @Override
    public ConnectorSyncJob configure(String tenantId, UUID sourceId, String streamName,
                                       boolean enabled, int intervalSeconds) {
        // Preserve pending retries and continuations when editing an enabled schedule.
        return jdbc.sql("""
                INSERT INTO connector_sync_jobs AS j (tenant_id, source_id, stream_name, enabled, interval_seconds)
                VALUES (:tenantId, :sourceId, :streamName, :enabled, :intervalSeconds)
                ON CONFLICT (tenant_id, source_id, stream_name) DO UPDATE
                SET enabled = EXCLUDED.enabled, interval_seconds = EXCLUDED.interval_seconds,
                    next_run_at = CASE WHEN NOT j.enabled AND EXCLUDED.enabled
                                       THEN statement_timestamp() ELSE j.next_run_at END,
                    updated_at = CASE WHEN (j.enabled, j.interval_seconds)
                                         IS DISTINCT FROM (EXCLUDED.enabled, EXCLUDED.interval_seconds)
                                      THEN statement_timestamp() ELSE j.updated_at END
                RETURNING
                """ + SCHEDULE_COLUMNS)
                .param("tenantId", tenantId).param("sourceId", sourceId).param("streamName", streamName)
                .param("enabled", enabled).param("intervalSeconds", intervalSeconds)
                .query(ConnectorSyncJob.class).single();
    }

    @Override
    public Optional<ConnectorSyncJob> find(String tenantId, UUID sourceId, String streamName) {
        return jdbc.sql("SELECT " + SCHEDULE_COLUMNS + """
                FROM connector_sync_jobs
                WHERE tenant_id = :tenantId AND source_id = :sourceId AND stream_name = :streamName
                """)
                .param("tenantId", tenantId).param("sourceId", sourceId).param("streamName", streamName)
                .query(ConnectorSyncJob.class).optional();
    }

    @Override
    @Transactional
    public Optional<ConnectorSyncClaim> claimNext() {
        return jdbc.sql("""
                WITH candidate AS (
                    SELECT tenant_id, source_id, stream_name
                    FROM connector_sync_jobs
                    WHERE enabled AND stream_name IN (:streams)
                      AND next_run_at <= statement_timestamp()
                      AND (lease_until IS NULL OR lease_until <= statement_timestamp())
                    ORDER BY next_run_at, tenant_id, source_id, stream_name
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE connector_sync_jobs AS j
                SET lease_token = :token, lease_until = clock_timestamp() + INTERVAL '30 seconds',
                    updated_at = clock_timestamp()
                FROM candidate AS c
                WHERE (j.tenant_id, j.source_id, j.stream_name) = (c.tenant_id, c.source_id, c.stream_name)
                RETURNING j.tenant_id, j.source_id, j.stream_name, j.lease_token, j.consecutive_failures
                """)
                .param("streams", streams.registeredStreamNames()).param("token", UUID.randomUUID())
                .query(ConnectorSyncClaim.class).optional();
    }

    @Override
    public boolean lockOwnedJob(ConnectorSyncClaim claim) {
        return owned("SELECT 1 FROM connector_sync_jobs " + OWNED + " FOR UPDATE", claim)
                .query(Integer.class).optional().isPresent();
    }

    @Override
    public boolean markSucceeded(ConnectorSyncClaim claim, boolean continuePaging) {
        return owned("""
                UPDATE connector_sync_jobs
                SET lease_token = NULL, lease_until = NULL,
                    consecutive_failures = 0, last_error_code = NULL,
                    last_success_at = statement_timestamp(), updated_at = statement_timestamp(),
                    next_run_at = statement_timestamp() +
                        (CASE WHEN :continuePaging THEN 1 ELSE interval_seconds END) * INTERVAL '1 second'
                """ + OWNED, claim)
                .param("continuePaging", continuePaging).update() == 1;
    }

    @Override
    public boolean defer(ConnectorSyncClaim claim, Instant eligibleAt, boolean providerRejected) {
        return owned("""
                UPDATE connector_sync_jobs
                SET lease_token = NULL, lease_until = NULL,
                    next_run_at = GREATEST(next_run_at, :eligibleAt),
                    consecutive_failures = consecutive_failures + :increment,
                    last_error_code = :error, updated_at = statement_timestamp()
                """ + OWNED, claim)
                .param("eligibleAt", eligibleAt.atOffset(ZoneOffset.UTC))
                .param("increment", providerRejected ? 1 : 0)
                .param("error", providerRejected ? "CRM_RATE_LIMITED" : "ACCOUNT_RATE_LIMITED")
                .update() == 1;
    }

    @Override
    public boolean markFailed(ConnectorSyncClaim claim, ConnectorRetryPolicy.Decision decision) {
        return owned("""
                UPDATE connector_sync_jobs
                SET lease_token = NULL, lease_until = NULL, enabled = enabled AND NOT :pause,
                    consecutive_failures = consecutive_failures + :increment,
                    last_error_code = :errorCode, updated_at = statement_timestamp(),
                    next_run_at = statement_timestamp() + :seconds * INTERVAL '1 second'
                """ + OWNED, claim)
                .param("pause", decision.pause()).param("increment", decision.countFailure() ? 1 : 0)
                .param("errorCode", decision.errorCode()).param("seconds", decision.delaySeconds())
                .update() == 1;
    }

    private JdbcClient.StatementSpec owned(String sql, ConnectorSyncClaim claim) {
        return jdbc.sql(sql).param("tenantId", claim.tenantId()).param("sourceId", claim.sourceId())
                .param("streamName", claim.streamName()).param("leaseToken", claim.leaseToken());
    }
}
