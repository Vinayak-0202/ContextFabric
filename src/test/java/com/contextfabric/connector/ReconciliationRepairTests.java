package com.contextfabric.connector;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.IngestionService;
import com.contextfabric.processing.EventWorker;
import com.contextfabric.source.RegisterSourceRequest;
import com.contextfabric.source.SourceService;
import com.contextfabric.source.SourceType;
import com.jayway.jsonpath.JsonPath;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {"contextfabric.processing.enabled=false", "contextfabric.crm.page-size=2"})
@AutoConfigureMockMvc
@Import(PostgresTestConfiguration.class)
class ReconciliationRepairTests {

    private static final String TENANT = UUID.randomUUID().toString();
    private static final String TOKEN = UUID.randomUUID().toString();
    private static final String BASE = "/api/v1/tenants/{tenant}/sources/{source}";
    private static final String STREAM = "customer-changes";
    private static final String SYNC = BASE + "/sync/" + STREAM;
    private static final String PREVIEW = SYNC + "/reconciliation/preview";
    private static final String REPAIR = SYNC + "/reconciliation/repair";
    private static final String REQUEST = """
            {"expectedCheckpointRevision":1,"externalEventIds":["CRM-EVT-102"]}
            """;
    private static final String BOTH = """
            {"expectedCheckpointRevision":1,"externalEventIds":["CRM-EVT-102","CRM-EVT-101"]}
            """;
    private static final String FIRST = """
            {"changeId":"CRM-EVT-101","eventType":"customer.created","customerId":"CUS-101",
             "name":"Alex Johnson","email":"alex@example.com","sourceVersion":1}
            """;
    private static final HttpServer CRM = startCrm();
    private static volatile HttpHandler handler;

    @Autowired private MockMvc mvc;
    @Autowired private JdbcClient jdbc;
    @Autowired private SourceService sources;
    @Autowired private CheckpointRepository checkpoints;
    @Autowired private EventWorker worker;
    @Autowired private TransactionTemplate transactions;
    @Autowired private IngestionService ingestion;
    @Autowired private JsonMapper json;
    @Autowired private HikariDataSource dataSource;
    private final AtomicInteger requests = new AtomicInteger();
    private UUID source;

    private static HttpServer startCrm() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/mock-crm", MockCrmServer.authenticated(Map.of("retail-001", TOKEN),
                    exchange -> handler.handle(exchange)));
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.start();
            return server;
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
    }

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry properties) {
        properties.add("contextfabric.crm.base-url", () -> "http://127.0.0.1:" + CRM.getAddress().getPort() + "/mock-crm");
        String grant = "contextfabric.mock-crm.accounts.retail-001.";
        properties.add(grant + "tenant-id", () -> TENANT);
        properties.add(grant + "credential-ref", () -> "repair-token");
        properties.add(grant + "streams", () -> "customer-changes,order-changes");
        properties.add("CF_PROVIDER_TOKEN_REPAIR_TOKEN", () -> TOKEN);
    }

    @BeforeEach
    void setUp() {
        jdbc.sql("INSERT INTO tenants(id, name) VALUES (?, 'RetailCo')").param(TENANT).update();
        source = sources.register(TENANT, new RegisterSourceRequest("CRM", SourceType.REST,
                new RegisterSourceRequest.Connection("MOCK_CRM", "retail-001"))).id();
        handler = exchange -> {
            requests.incrementAndGet();
            MockCrmServer.handle(exchange, "normal");
        };
    }

    @AfterEach
    void cleanUp() {
        for (String table : List.of("reconciliation_repairs", "connector_checkpoints", "customers", "raw_events",
                "provider_rate_limits", "source_connections", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id = ?").param(TENANT).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id = ?").param(TENANT).update();
    }

    @AfterAll
    static void stopCrm() {
        CRM.stop(0);
    }

    private void initialSync(String... items) throws Exception {
        var normal = handler;
        String page = """
                {"items":[%s],"nextCursor":"cursor-002","hasMore":true}
                """.formatted(String.join(",", items));
        handler = exchange -> MockCrmServer.respond(exchange, 200, page);
        mvc.perform(post(SYNC, TENANT, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.checkpointRevision").value(1));
        handler = normal;
    }

    private ResultActions repair(String body) throws Exception {
        return mvc.perform(post(REPAIR, TENANT, source).contentType("application/json").content(body));
    }

    @Test
    void recoversOnlySelectedIdsAndReportsMixedOutcomesInIdOrder() throws Exception {
        initialSync();
        repair(REQUEST).andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(1));
        assertThat(jdbc.sql("SELECT external_event_id FROM raw_events WHERE source_id=?")
                .param(source).query(String.class).list()).containsExactly("CRM-EVT-102");

        repair(BOTH).andExpect(status().isOk())
                .andExpect(jsonPath("$.requested").value(2))
                .andExpect(jsonPath("$.inserted").value(1))
                .andExpect(jsonPath("$.alreadyPresent").value(1))
                .andExpect(jsonPath("$.results[0].externalEventId").value("CRM-EVT-101"))
                .andExpect(jsonPath("$.results[0].outcome").value("REPAIRED"))
                .andExpect(jsonPath("$.results[1].externalEventId").value("CRM-EVT-102"))
                .andExpect(jsonPath("$.results[1].outcome").value("ALREADY_PRESENT"));
        assertThat(count("raw_events")).isEqualTo(2);
    }

    @Test
    void rejectsInvalidRequestsAndCallerSuppliedContentBeforeProviderTraffic() throws Exception {
        initialSync();
        for (String revision : List.of("0", "-1", "1.1", "null", "\"1\"", "9223372036854775808")) {
            repair(REQUEST.replace(":1,", ":" + revision + ",")).andExpect(status().isBadRequest());
        }
        for (String ids : List.of("null", "[]", "[null]", "[1]", "[\" \"]", "[\"a\",\"a\"]",
                "[\"a\",\"b\",\"c\"]", "[\"" + "x".repeat(201) + "\"]")) {
            repair(REQUEST.replace("[\"CRM-EVT-102\"]", ids)).andExpect(status().isBadRequest());
        }
        for (String extra : List.of("payload", "sourceVersion", "cursor", "credentials")) {
            repair(REQUEST.replace("}", ",\"" + extra + "\":1}")).andExpect(status().isBadRequest());
        }
        repair("{}").andExpect(status().isBadRequest());
        assertThat(requests.get()).isZero();
        assertNoRepair();
    }

    @Test
    void checksScopeCheckpointAndRevisionBeforeProviderTraffic() throws Exception {
        mvc.perform(post(REPAIR, "other", source).contentType("application/json").content(REQUEST))
                .andExpect(status().isNotFound());
        for (String stream : List.of("order-changes", "unknown")) {
            mvc.perform(post(REPAIR.replace(STREAM, stream), TENANT, source).contentType("application/json")
                    .content(REQUEST)).andExpect(status().isBadRequest());
        }
        repair(REQUEST).andExpect(status().isConflict());
        assertThat(checkpoints.findCheckpoint(TENANT, source, STREAM)).isEmpty();
        checkpoints.getOrCreateCheckpoint(TENANT, source, STREAM);
        repair(REQUEST).andExpect(status().isConflict());
        initialSync();
        repair(REQUEST.replace(":1,", ":2,")).andExpect(status().isConflict());
        jdbc.sql("UPDATE source_connections SET credential_ref='revoked' WHERE source_id=?").param(source).update();
        repair(REQUEST).andExpect(status().isForbidden());
        assertThat(requests.get()).isZero();
        assertNoRepair();
    }

    @Test
    void rejectsMissingSelectionBoundaryMismatchAndInvalidHistory() throws Exception {
        initialSync();
        repair(BOTH.replace("CRM-EVT-102", "missing")).andExpect(status().isConflict());
        handler = exchange -> MockCrmServer.respond(exchange, 200, """
                {"items":[%s],"nextCursor":"different","hasMore":false}
                """.formatted(FIRST));
        repair(REQUEST.replace("102", "101")).andExpect(status().isConflict());
        handler = exchange -> MockCrmServer.respond(exchange, 200, """
                {"items":[%s,%s],"nextCursor":"cursor-002","hasMore":false}
                """.formatted(FIRST, FIRST));
        repair(REQUEST).andExpect(status().isBadGateway());
        handler = exchange -> MockCrmServer.handle(exchange, "invalid-json");
        repair(REQUEST).andExpect(status().isBadGateway());
        assertNoRepair();
    }

    @Test
    void usesSharedQuotaAndRespectsProviderCooldown() throws Exception {
        initialSync();
        handler = exchange -> {
            requests.incrementAndGet();
            exchange.getResponseHeaders().set("Retry-After", "120");
            MockCrmServer.handle(exchange, "429");
        };
        repair(REQUEST).andExpect(status().isTooManyRequests()).andExpect(header().string("Retry-After", "120"));
        repair(REQUEST).andExpect(status().isTooManyRequests());
        mvc.perform(post(PREVIEW, TENANT, source)).andExpect(status().isTooManyRequests());
        assertThat(requests.get()).isOne();
        assertNoRepair();
    }

    @Test
    void initialSyncCanExhaustQuotaBeforeRepair() throws Exception {
        jdbc.sql("""
                INSERT INTO provider_rate_limits(tenant_id, source_id, capacity, refill_per_second, tokens)
                VALUES (?, ?, 1, 0.001, 1)
                """).param(TENANT).param(source).update();
        initialSync();
        repair(REQUEST).andExpect(status().isTooManyRequests()).andExpect(header().exists("Retry-After"));
        assertThat(requests.get()).isZero();
        assertNoRepair();
    }

    @Test
    void conflictOnSecondIdRollsBackFirstInsertAndPreservesOriginal() throws Exception {
        initialSync(FIRST.replace("101", "102"));
        var checkpoint = checkpoints.findCheckpoint(TENANT, source, STREAM);
        repair(BOTH).andExpect(status().isConflict()).andExpect(jsonPath("$.detail").isString());
        assertThat(jdbc.sql("SELECT external_event_id FROM raw_events WHERE source_id=?")
                .param(source).query(String.class).list()).containsExactly("CRM-EVT-102");
        assertThat(jdbc.sql("SELECT payload->>'name' FROM raw_events WHERE source_id=?")
                .param(source).query(String.class).single()).isEqualTo("Alex Johnson");
        assertThat(count("reconciliation_repairs")).isZero();
        assertThat(checkpoints.findCheckpoint(TENANT, source, STREAM)).isEqualTo(checkpoint);
    }

    @Test
    void recoveringAnOlderVersionCannotRegressTheCurrentCustomer() throws Exception {
        initialSync(FIRST.replace("CRM-EVT-101", "newer").replace("customer.created", "customer.updated")
                .replace("Alex Johnson", "New Name").replace("\"sourceVersion\":1", "\"sourceVersion\":5"));
        worker.runOnce();
        String sql = "SELECT row_to_json(c)::text FROM customers c WHERE source_id=?";
        String before = jdbc.sql(sql).param(source).query(String.class).single();
        repair(REQUEST.replace("102", "101")).andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(1));
        worker.runOnce();
        assertThat(jdbc.sql(sql).param(source).query(String.class).single()).isEqualTo(before);
        assertThat(jdbc.sql("SELECT count(*) FROM raw_events WHERE source_id=? AND status='COMPLETED'")
                .param(source).query(Integer.class).single()).isEqualTo(2);
    }

    private void assertNoRepair() {
        assertThat(count("raw_events")).isZero();
        assertThat(count("reconciliation_repairs")).isZero();
    }

    @Test
    void overlappingRepairsWithReversedSelectionsInsertEachReceiptOnce() throws Exception {
        initialSync();
        var bothFetching = new CountDownLatch(2);
        handler = exchange -> {
            bothFetching.countDown();
            waitFor(bothFetching);
            MockCrmServer.handle(exchange, "normal");
        };
        String reversed = """
                {"expectedCheckpointRevision":1,"externalEventIds":["CRM-EVT-101","CRM-EVT-102"]}
                """;
        try (var pool = Executors.newFixedThreadPool(2)) {
            var left = pool.submit(() -> repair(BOTH));
            var right = pool.submit(() -> repair(reversed));
            var inserted = new ArrayList<Integer>();
            for (var request : List.of(left, right)) {
                var result = request.get(10, TimeUnit.SECONDS).andExpect(status().isOk())
                        .andExpect(jsonPath("$.results[0].externalEventId").value("CRM-EVT-101"))
                        .andExpect(jsonPath("$.results[1].externalEventId").value("CRM-EVT-102"));
                inserted.add(JsonPath.read(result.andReturn().getResponse().getContentAsString(), "$.inserted"));
            }
            assertThat(inserted).containsExactlyInAnyOrder(0, 2);
        }
        assertThat(count("raw_events")).isEqualTo(2);
        assertThat(count("reconciliation_repairs")).isEqualTo(2);
    }

    @Test
    void repairWaitsForConcurrentDirectIngestionThenSeesItsCommittedReceipt() throws Exception {
        initialSync();
        var event = new IngestEventRequest("CRM-EVT-102", "customer.created", json.createObjectNode()
                .put("customerId", "CUS-102").put("name", "Sam").put("email", "sam@example.com")
                .put("sourceVersion", 1));
        try (var pool = Executors.newSingleThreadExecutor()) {
            var pending = transactions.execute(tx -> {
                assertThat(ingestion.ingest(TENANT, source, event).created()).isTrue();
                var repair = pool.submit(() -> repair(REQUEST));
                awaitBlockedStatement("INSERT INTO raw_events");
                return repair;
            });
            pending.get(10, TimeUnit.SECONDS).andExpect(status().isOk())
                    .andExpect(jsonPath("$.results[0].outcome").value("ALREADY_PRESENT"));
        }
        assertThat(count("raw_events")).isOne();
        assertThat(count("reconciliation_repairs")).isOne();
    }

    @Test
    void revisionChangeWhileWaitingForFinalLockRollsBackAllInserts() throws Exception {
        initialSync();
        try (var pool = Executors.newSingleThreadExecutor()) {
            var pending = transactions.execute(tx -> {
                var original = checkpoints.lockCheckpoint(TENANT, source, STREAM).orElseThrow();
                var repair = pool.submit(() -> repair(BOTH));
                awaitBlockedStatement("FROM connector_checkpoints");
                assertThat(checkpoints.advanceCheckpoint(original, original.cursorValue())).isTrue();
                return repair;
            });
            pending.get(10, TimeUnit.SECONDS).andExpect(status().isConflict());
        }
        assertNoRepair();
        assertThat(checkpoints.findCheckpoint(TENANT, source, STREAM).orElseThrow().revision()).isEqualTo(2);
    }

    private void awaitBlockedStatement(String statement) {
        // Observe actual PostgreSQL contention from another connection before releasing the winning write.
        int blocker = jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single();
        await().atMost(10, TimeUnit.SECONDS).until(() -> jdbc.sql("""
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity
                    WHERE ? = ANY(pg_blocking_pids(pid)) AND position(? IN query) > 0
                )
                """).param(blocker).param(statement).query(Boolean.class).single());
    }

    @Test
    void syncCanAdvanceDuringRepairHttpWithoutWaitingForAnyDatabaseLock() throws Exception {
        initialSync();
        var fetching = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        handler = exchange -> {
            if ("limit=2".equals(exchange.getRequestURI().getRawQuery())) {
                fetching.countDown();
                waitFor(release);
            }
            MockCrmServer.handle(exchange, "normal");
        };
        try (var pool = Executors.newSingleThreadExecutor()) {
            var pending = pool.submit(() -> repair(REQUEST));
            try {
                assertThat(fetching.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(dataSource.getHikariPoolMXBean().getActiveConnections()).isZero();
                mvc.perform(post(SYNC, TENANT, source)).andExpect(status().isOk())
                        .andExpect(jsonPath("$.checkpointRevision").value(2));
            } finally {
                release.countDown();
            }
            pending.get(10, TimeUnit.SECONDS).andExpect(status().isConflict());
        }
        assertThat(jdbc.sql("SELECT external_event_id FROM raw_events WHERE source_id=?")
                .param(source).query(String.class).list()).containsExactly("CRM-EVT-103");
        assertThat(count("reconciliation_repairs")).isZero();
    }

    private static void waitFor(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IOException("Timed out waiting for test request");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException(failure);
        }
    }

    @Test
    void databaseRejectingAuditAlsoRollsBackRecoveredReceipt() throws Exception {
        initialSync();
        jdbc.sql("ALTER TABLE reconciliation_repairs ADD CONSTRAINT test_reject_audit CHECK (inserted_count = 0)")
                .update();
        try {
            assertThatThrownBy(() -> repair(REQUEST)).hasCauseInstanceOf(DataIntegrityViolationException.class);
            assertNoRepair();
        } finally {
            jdbc.sql("ALTER TABLE reconciliation_repairs DROP CONSTRAINT test_reject_audit").update();
        }
    }

    private String originalReceipt() {
        return jdbc.sql("""
                SELECT row_to_json(r)::text FROM raw_events r
                WHERE tenant_id = ? AND source_id = ? AND external_event_id = 'CRM-EVT-101'
                """).param(TENANT).param(source).query(String.class).single();
    }

    private int count(String table) {
        return jdbc.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = ? AND source_id = ?")
                .param(TENANT).param(source).query(Integer.class).single();
    }

    @Test
    void recoversMissedChangeAuditsEverySuccessAndLeavesProjectionToWorker() throws Exception {
        handler = MockCrmServer.customerHandler("omit-102-once");
        mvc.perform(post(SYNC, TENANT, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.inserted").value(1)).andExpect(jsonPath("$.checkpointRevision").value(1));
        worker.runOnce();
        String before = originalReceipt();
        var checkpoint = checkpoints.findCheckpoint(TENANT, source, STREAM).orElseThrow();
        mvc.perform(post(PREVIEW, TENANT, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.missing").value(1))
                .andExpect(jsonPath("$.discrepancies[0].externalEventId").value("CRM-EVT-102"));

        var result = repair(REQUEST).andExpect(status().isOk());
        String body = result.andReturn().getResponse().getContentAsString();
        UUID repairId = UUID.fromString(JsonPath.read(body, "$.repairId"));
        result.andExpect(content().json("""
                {"repairId":"%s","streamName":"customer-changes","checkpointRevision":1,
                 "requested":1,"inserted":1,"alreadyPresent":0,
                 "results":[{"externalEventId":"CRM-EVT-102","outcome":"REPAIRED"}]}
                """.formatted(repairId), JsonCompareMode.STRICT));
        assertThat(count("raw_events")).isEqualTo(2);
        assertThat(count("customers")).isOne();
        assertThat(jdbc.sql("SELECT status FROM raw_events WHERE source_id=? AND external_event_id='CRM-EVT-102'")
                .param(source).query(String.class).single()).isEqualTo("RECEIVED");
        assertThat(jdbc.sql("""
                SELECT count(*) FROM reconciliation_repairs
                WHERE id=? AND tenant_id=? AND source_id=? AND stream_name=? AND captured_revision=1
                  AND inserted_count=1 AND already_present_count=0 AND completed_at IS NOT NULL
                  AND requested_event_ids='["CRM-EVT-102"]'::jsonb
                  AND results='[{"externalEventId":"CRM-EVT-102","outcome":"REPAIRED"}]'::jsonb
                """).param(repairId).param(TENANT).param(source).param(STREAM).query(Integer.class).single()).isOne();

        worker.runOnce();
        assertThat(jdbc.sql("SELECT name FROM customers WHERE source_id=? AND external_customer_id='CUS-102'")
                .param(source).query(String.class).single()).isEqualTo("Sam");
        mvc.perform(post(PREVIEW, TENANT, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.matched").value(2)).andExpect(jsonPath("$.missing").value(0));
        repair(REQUEST).andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(0))
                .andExpect(jsonPath("$.alreadyPresent").value(1))
                .andExpect(jsonPath("$.results[0].outcome").value("ALREADY_PRESENT"));
        assertThat(count("raw_events")).isEqualTo(2);
        assertThat(count("reconciliation_repairs")).isEqualTo(2);
        assertThat(originalReceipt()).isEqualTo(before);
        assertThat(checkpoints.findCheckpoint(TENANT, source, STREAM)).contains(checkpoint);
    }
}
