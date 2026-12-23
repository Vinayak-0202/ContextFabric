package com.contextfabric.reconciliation;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.sync.SyncPage;
import com.contextfabric.connector.sync.SyncPageWriter;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.RawEventRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@Import(PostgresTestConfiguration.class)
class ReconciliationReaderTests {

    @Autowired private JdbcClient jdbc;
    @Autowired private JsonMapper json;
    @Autowired private CheckpointRepository checkpoints;
    @Autowired private SyncPageWriter writer;
    @Autowired private ReconciliationReader reader;
    @MockitoSpyBean private RawEventRepository receipts;

    private final String tenant = UUID.randomUUID().toString();
    private final UUID source = UUID.randomUUID();

    @AfterEach
    void cleanUp() {
        for (String table : List.of("connector_checkpoints", "raw_events", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id = ?").param(tenant).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id = ?").param(tenant).update();
    }

    @Test
    void receiptCommittedAfterCheckpointRereadAppearsOnlyInTheNextSnapshot() throws Exception {
        jdbc.sql("INSERT INTO tenants(id, name) VALUES (?, 'RetailCo')").param(tenant).update();
        jdbc.sql("INSERT INTO sources(id, tenant_id, name, type) VALUES (?, ?, 'CRM', 'REST')")
                .param(source).param(tenant).update();
        var initial = checkpoints.getOrCreateCheckpoint(tenant, source, "customer-changes");
        var first = new IngestEventRequest("E1", "customer.created", json.createObjectNode().put("name", "Alex"));
        var second = new IngestEventRequest("E2", "customer.created", json.createObjectNode().put("name", "Sam"));
        var history = Map.of("E1", first, "E2", second);
        writer.persistPage(new SyncPage(initial, List.of(first), "a", false));
        var captured = checkpoints.findCheckpoint(tenant, source, initial.streamName()).orElseThrow();

        try (var pool = Executors.newSingleThreadExecutor()) {
            // Pause just before the real batch SELECT and commit a page on another connection.
            doAnswer(invocation -> {
                pool.submit(() -> writer.persistPage(new SyncPage(captured, List.of(second), "a", false)))
                        .get(10, TimeUnit.SECONDS);
                return invocation.callRealMethod();
            }).doCallRealMethod().when(receipts).findByExternalIdentities(tenant, source, history.keySet());

            var report = reader.compare(captured, "a", history);
            verify(receipts).findByExternalIdentities(tenant, source, history.keySet());
            assertThat(report.status()).isEqualTo(ReconciliationStatus.COMPLETED);
            assertThat(report.checkpointRevision()).isOne();
            assertThat(report.discrepancies()).containsExactly(new Discrepancy("E2", DiscrepancyType.MISSING));
        }

        var current = checkpoints.findCheckpoint(tenant, source, initial.streamName()).orElseThrow();
        assertThat(current.revision()).isEqualTo(2);
        assertThat(reader.compare(current, "a", history).matched()).isEqualTo(2);
    }
}
