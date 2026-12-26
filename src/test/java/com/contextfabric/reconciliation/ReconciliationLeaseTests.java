package com.contextfabric.reconciliation;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import javax.sql.DataSource;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.stream.FetchedPage;
import com.contextfabric.ingestion.IngestEventRequest;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
class ReconciliationLeaseTests {

    @Autowired private JdbcClient jdbc;
    @Autowired private DataSource dataSource;
    @Autowired private ReconciliationRunRepository runs;
    @Autowired private ReconciliationRunWriter writer;
    @Autowired private JsonMapper json;

    private final String tenant = UUID.randomUUID().toString();

    private UUID create(String account) {
        UUID source = UUID.randomUUID();
        jdbc.sql("INSERT INTO tenants(id, name) VALUES (?, 'Retail') ON CONFLICT DO NOTHING").param(tenant).update();
        jdbc.sql("INSERT INTO sources(id, tenant_id, name, type) VALUES (?, ?, ?, 'REST')")
                .param(source).param(tenant).param(account).update();
        jdbc.sql("""
                INSERT INTO source_connections(tenant_id, source_id, provider_code, provider_account_id, credential_ref)
                VALUES (?, ?, 'MOCK_CRM', ?, 'lab')
                """).param(tenant).param(source).param(account).update();
        var target = new ConnectorCheckpoint(tenant, source, "customer-changes", "target", 1);
        return runs.create(target, 2, 100, ReconciliationExecutionMode.AUTOMATIC).id();
    }

    private FetchedPage page() {
        return new FetchedPage(List.of(new IngestEventRequest("E1", "customer.created", json.createObjectNode())),
                "target", false);
    }

    @AfterEach
    void clean() {
        for (String table : List.of("reconciliation_run_events", "reconciliation_scan_pages")) {
            jdbc.sql("DELETE FROM " + table + " WHERE run_id IN (SELECT id FROM reconciliation_runs WHERE tenant_id=?)")
                    .param(tenant).update();
        }
        for (String table : List.of("reconciliation_runs", "source_connections", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id=?").param(tenant).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id=?").param(tenant).update();
    }

    @Test
    void upgradePreservesOldProgressAndConstraints() {
        var flyway = Flyway.configure().dataSource(dataSource).schemas("upgrade_v13");
        flyway.target("12").load().migrate();
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO upgrade_v13.tenants(id,name) VALUES ('old','Retail')").update();
        jdbc.sql("INSERT INTO upgrade_v13.sources(id,tenant_id,name,type) VALUES (?,'old','CRM','REST')")
                .param(id).update();
        jdbc.sql("""
                INSERT INTO upgrade_v13.source_connections(tenant_id,source_id,provider_code,provider_account_id,credential_ref)
                VALUES ('old',?,'MOCK_CRM','old','lab')
                """).param(id).update();
        jdbc.sql("""
                INSERT INTO upgrade_v13.reconciliation_runs
                    (id,tenant_id,source_id,stream_name,target_cursor,target_checkpoint_revision,page_size,max_pages,
                     next_scan_cursor,run_revision,pages_processed,checked_count,matched_count)
                VALUES (?,'old',?,'customer-changes','end',7,2,100,'first',1,1,2,2)
                """).param(id).param(id).update();
        flyway.target("13").load().migrate();
        assertThat(jdbc.sql("""
                SELECT id FROM upgrade_v13.reconciliation_runs WHERE execution_mode='MANUAL' AND next_attempt_at IS NULL
                    AND next_scan_cursor='first' AND run_revision=1 AND matched_count=2 AND target_checkpoint_revision=7
                """).query(UUID.class).single()).isEqualTo(id);
        for (String change : List.of("completed_at=now()", "next_attempt_at=now()", "lease_until=now()",
                "consecutive_failures=-1", "execution_mode='AUTOMATIC'", "status='INCONCLUSIVE',completed_at=now()")) {
            assertThatThrownBy(() -> jdbc.sql("UPDATE upgrade_v13.reconciliation_runs SET " + change).update())
                    .isInstanceOf(DataIntegrityViolationException.class);
        }
    }

    @Test
    void skipsLockedCandidateWithoutWaitingForIt() throws Exception {
        UUID first = create("locked");
        UUID other = create("other");
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT id FROM reconciliation_runs WHERE id=? FOR UPDATE")) {
            connection.setAutoCommit(false);
            statement.setObject(1, first);
            statement.execute();
            try (var executor = Executors.newSingleThreadExecutor()) {
                var result = executor.submit(runs::claimNext);
                try {
                    assertThat(result.get(5, TimeUnit.SECONDS).orElseThrow().id()).isEqualTo(other);
                } finally {
                    connection.rollback();
                }
            }
        }
        assertThat(runs.claimNext().orElseThrow().id()).isEqualTo(first);
    }

    @Test
    void sameRevisionNewOwnerRejectsOldSuccessAndFailure() {
        UUID id = create("reclaimed");
        var old = runs.claimNext().orElseThrow();
        assertThat(runs.claimNext()).isEmpty();
        jdbc.sql("UPDATE reconciliation_runs SET lease_until=clock_timestamp() WHERE id=?").param(id).update();
        assertThatThrownBy(() -> writer.commitPage(old, page())).isInstanceOf(StaleReconciliationLeaseException.class);
        var current = runs.claimNext().orElseThrow();
        assertThat(current.leaseToken()).isNotNull().isNotEqualTo(old.leaseToken());
        assertThat(current.runRevision()).isEqualTo(old.runRevision());
        assertThatThrownBy(() -> writer.commitPage(old, page())).isInstanceOf(StaleReconciliationLeaseException.class);
        var retry = new ReconciliationRetryPolicy.Decision("CRM_TIMEOUT", 1, 5, null, null);
        assertThatThrownBy(() -> runs.recordFailure(old, retry)).isInstanceOf(StaleReconciliationLeaseException.class);
        assertThat(runs.get(tenant, current.sourceId(), current.streamName(), id)).isEqualTo(current);
        writer.commitPage(current, page());
        assertThat(runs.claimNext()).isEmpty();
        assertThat(jdbc.sql("SELECT count(*) FROM reconciliation_run_events WHERE run_id=?")
                .param(id).query(Integer.class).single()).isOne();
    }

    @Test
    void expirationAfterObservationInsertRollsBackEntirePage() {
        UUID id = create("expiry");
        var claim = runs.claimNext().orElseThrow();
        // Force expiration inside this transaction, precisely between the insert and final fenced UPDATE.
        jdbc.sql("""
                CREATE FUNCTION test_expire_run() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    UPDATE reconciliation_runs SET lease_until=clock_timestamp() WHERE id=NEW.run_id;
                    RETURN NEW;
                END $$
                """).update();
        try {
            jdbc.sql("""
                    CREATE TRIGGER test_expire AFTER INSERT ON reconciliation_run_events
                    FOR EACH ROW EXECUTE FUNCTION test_expire_run()
                    """).update();
            assertThatThrownBy(() -> writer.commitPage(claim, page())).isInstanceOf(StaleReconciliationLeaseException.class);
            assertThat(runs.get(tenant, claim.sourceId(), claim.streamName(), id)).isEqualTo(claim);
            for (String table : List.of("reconciliation_scan_pages", "reconciliation_run_events")) {
                assertThat(jdbc.sql("SELECT count(*) FROM " + table + " WHERE run_id=?")
                        .param(id).query(Integer.class).single()).isZero();
            }
        } finally {
            jdbc.sql("DROP FUNCTION test_expire_run() CASCADE").update();
        }
    }
}
