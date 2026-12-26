package com.contextfabric.connector;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.ingestion.RawEventRepository;
import com.contextfabric.reconciliation.ReconciliationRunJobRunner;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {"contextfabric.processing.enabled=false", "contextfabric.crm.page-size=2",
        "contextfabric.crm.request-timeout=2s", "contextfabric.reconciliation.max-pages=3"})
@AutoConfigureMockMvc
@Import(PostgresTestConfiguration.class)
class ReconciliationRunTests {

    private static final String TENANT = UUID.randomUUID().toString();
    private static final String TOKEN = UUID.randomUUID().toString();
    private static final String STREAM = "customer-changes";
    private static final String SYNC = "/api/v1/tenants/{tenant}/sources/{source}/sync/" + STREAM;
    private static final String RUNS = SYNC + "/reconciliation/runs";
    private static final String RUN = RUNS + "/{id}";
    private static final String STEP = RUN + "/step";
    private static final String ITEMS = RUN + "/discrepancies";
    private static final AtomicInteger calls = new AtomicInteger();
    private static volatile HttpHandler handler;
    private static final HttpServer CRM = startCrm();

    @Autowired private MockMvc mvc;
    @Autowired private ReconciliationRunJobRunner worker;
    @Autowired private JdbcClient jdbc;
    @Autowired private SourceService sources;
    @Autowired private CheckpointRepository checkpoints;
    @Autowired private HikariDataSource pool;
    @MockitoSpyBean private RawEventRepository receipts;
    private UUID source;

    private static HttpServer startCrm() {
        try {
            var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/mock-crm", MockCrmServer.authenticated(Map.of("scan-lab", TOKEN, "retail-001", TOKEN),
                    exchange -> {
                        calls.incrementAndGet();
                        handler.handle(exchange);
                    }));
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
        for (String account : List.of("retail-001", "scan-lab")) {
            String grant = "contextfabric.mock-crm.accounts." + account + ".";
            properties.add(grant + "tenant-id", () -> TENANT);
            properties.add(grant + "credential-ref", () -> account);
            properties.add(grant + "streams", () -> "customer-changes,order-changes");
        }
        properties.add("CF_PROVIDER_TOKEN_RETAIL_001", () -> TOKEN);
        properties.add("CF_PROVIDER_TOKEN_SCAN_LAB", () -> TOKEN);
    }

    private UUID register(String account) {
        return sources.register(TENANT, new RegisterSourceRequest("CRM", SourceType.REST,
                new RegisterSourceRequest.Connection("MOCK_CRM", account))).id();
    }

    @BeforeEach
    void setUp() {
        jdbc.sql("INSERT INTO tenants(id, name) VALUES (?, 'RetailCo')").param(TENANT).update();
        source = register("retail-001");
        handler = MockCrmServer.customerHandler("normal");
        calls.set(0);
    }

    @AfterEach
    void cleanUp() {
        for (String table : List.of("reconciliation_run_events", "reconciliation_scan_pages")) {
            jdbc.sql("DELETE FROM " + table + " WHERE run_id IN (SELECT id FROM reconciliation_runs WHERE tenant_id=?)")
                    .param(TENANT).update();
        }
        for (String table : List.of("reconciliation_runs", "connector_sync_jobs", "connector_checkpoints", "customers",
                "raw_events", "provider_rate_limits", "source_connections", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id=?").param(TENANT).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id=?").param(TENANT).update();
    }

    @AfterAll
    static void stopCrm() {
        CRM.stop(0);
    }

    private void sync() throws Exception {
        mvc.perform(post(SYNC, TENANT, source)).andExpect(status().isOk());
    }

    private ResultActions requestAutomatic() throws Exception {
        return mvc.perform(post(RUNS, TENANT, source).contentType("application/json")
                .content("{\"executionMode\":\"AUTOMATIC\"}"));
    }

    private UUID automatic() throws Exception {
        String body = requestAutomatic().andExpect(status().isCreated())
                .andExpect(jsonPath("$.executionMode").value("AUTOMATIC"))
                .andExpect(jsonPath("$.consecutiveFailures").value(0))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andReturn().getResponse().getContentAsString();
        assertThat(body).doesNotContain("lease", TOKEN, "cursor");
        return UUID.fromString(JsonPath.read(body, "$.runId"));
    }

    private void makeDue(UUID run) {
        assertThat(jdbc.sql("""
                UPDATE reconciliation_runs SET next_attempt_at=clock_timestamp()
                WHERE id=? AND status='RUNNING' AND lease_token IS NULL
                """).param(run).update()).isOne();
    }

    private void assertReleased(UUID id, boolean terminal) {
        assertThat(jdbc.sql("""
                SELECT lease_token IS NULL AND lease_until IS NULL AND (next_attempt_at IS NULL) = ?
                FROM reconciliation_runs WHERE id=?
                """).param(terminal).param(id).query(Boolean.class).single()).isTrue();
    }

    @Test
    void emptyPostWithDefaultFormContentTypeStillStartsManualRun() throws Exception {
        sync();
        String form = "application/x-www-form-urlencoded;charset=UTF-8";
        String body = mvc.perform(post(RUNS, TENANT, source).contentType(form).header("Content-Length", "0"))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.executionMode").doesNotExist())
                .andReturn().getResponse().getContentAsString();
        mvc.perform(post(RUNS, TENANT, source).contentType(form).content("executionMode=AUTOMATIC"))
                .andExpect(status().isUnsupportedMediaType());
        assertThat(calls.get()).isOne();
        step(UUID.fromString(JsonPath.read(body, "$.runId")), 0).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"));
    }

    @Test
    void automaticStepsAreExclusiveAndManualRunsRemainIndependent() throws Exception {
        sync();
        for (String body : List.of("{\"executionMode\":0}", "{\"executionMode\":\"OTHER\"}",
                "{\"executionMode\":null}", "{\"leaseToken\":\"x\"}")) {
            mvc.perform(post(RUNS, TENANT, source).contentType("application/json").content(body))
                    .andExpect(status().isBadRequest());
        }
        UUID id = automatic();
        requestAutomatic().andExpect(status().isConflict());
        step(id, 0).andExpect(status().isConflict());
        UUID manual = start();
        mvc.perform(post(RUNS, TENANT, source).contentType("application/json")
                .content("{\"executionMode\":\"MANUAL\"}")).andExpect(status().isCreated());
        assertThat(calls.get()).isOne();
        worker.runOnce();
        worker.runOnce();
        assertThat(calls.get()).isEqualTo(2);
        assertThat(progress(manual)).contains("\"runRevision\":0");
        assertThat(progress(id)).contains("COMPLETED");
        assertReleased(id, true);
        automatic();
    }

    @Test
    void automaticRunCommitsOnePagePerClaimWithoutChangingBusinessState() throws Exception {
        handler = MockCrmServer.customerHandler("omit-102-once");
        sync();
        sync();
        String before = businessRows();
        UUID id = automatic();
        worker.runOnce();
        assertReleased(id, false);
        assertThat(progress(id)).contains("\"pagesProcessed\":1", "\"missing\":1", "RUNNING");
        assertThat(jdbc.sql("SELECT next_attempt_at - updated_at >= interval '0.99 second' FROM reconciliation_runs WHERE id=?")
                .param(id).query(Boolean.class).single()).isTrue();
        makeDue(id);
        worker.runOnce();
        assertReleased(id, true);
        assertThat(progress(id)).contains("COMPLETED", "\"checked\":3", "\"matched\":2", "\"missing\":1",
                "\"conflicts\":0", "\"runRevision\":2", "\"consecutiveFailures\":0");
        mvc.perform(get(ITEMS, TENANT, source, id)).andExpect(jsonPath("$.provisional").value(false))
                .andExpect(jsonPath("$.items[0].externalEventId").value("CRM-EVT-102"));
        assertThat(businessRows()).isEqualTo(before);
        assertThat(count(id, "reconciliation_scan_pages")).isEqualTo(2);
        assertThat(count(id, "reconciliation_run_events")).isEqualTo(3);
    }

    @Test
    void workerCommitsClaimBeforeHttpAndOtherPollersSkipIt() throws Exception {
        sync();
        UUID id = automatic();
        var fetching = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        handler = exchange -> {
            fetching.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IOException(ex);
            }
            MockCrmServer.handle(exchange, "normal");
        };
        try (var executor = Executors.newSingleThreadExecutor()) {
            var first = executor.submit(worker::runOnce);
            try {
                assertThat(fetching.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
                assertThat(jdbc.sql("SELECT lease_token FROM reconciliation_runs WHERE id=?")
                        .param(id).query(UUID.class).single()).isNotNull();
                worker.runOnce();
                assertThat(calls.get()).isEqualTo(2);
            } finally {
                release.countDown();
            }
            first.get(10, TimeUnit.SECONDS);
        }
        assertThat(progress(id)).contains("COMPLETED");
        assertReleased(id, true);
    }

    @Test
    void localQuotaDefersOnlyOneAccountAndPreservesPreviousFailureCount() throws Exception {
        sync();
        UUID first = source;
        UUID deferred = automatic();
        handler = MockCrmServer.customerHandler("503");
        worker.runOnce();
        handler = MockCrmServer.customerHandler("normal");
        jdbc.sql("""
                UPDATE provider_rate_limits SET tokens=0, last_refill_at=clock_timestamp(), refill_per_second=0.01
                WHERE source_id=?
                """).param(first).update();
        makeDue(deferred);
        worker.runOnce();
        assertReleased(deferred, false);
        assertThat(calls.get()).isEqualTo(2);
        String waiting = progress(deferred);
        assertThat(waiting).contains("ACCOUNT_RATE_LIMITED", "nextAttemptAt", "\"consecutiveFailures\":1", "\"runRevision\":0");
        source = register("scan-lab");
        sync();
        UUID other = automatic();
        worker.runOnce();
        assertThat(progress(other)).contains("COMPLETED");
        source = first;
        assertThat(progress(deferred)).isEqualTo(waiting);
        jdbc.sql("UPDATE provider_rate_limits SET tokens=1 WHERE source_id=?").param(first).update();
        makeDue(deferred);
        worker.runOnce();
        assertThat(progress(deferred)).contains("COMPLETED", "\"consecutiveFailures\":0").doesNotContain("lastErrorCode", "nextAttemptAt");
    }

    @Test
    void upstreamLimitRespectsSharedCooldown() throws Exception {
        sync();
        UUID id = automatic();
        handler = exchange -> {
            exchange.getResponseHeaders().set("Retry-After", "45");
            MockCrmServer.respond(exchange, 429, "{}");
        };
        worker.runOnce();
        assertThat(progress(id)).contains("CRM_RATE_LIMITED", "\"consecutiveFailures\":1", "RUNNING");
        assertReleased(id, false);
        assertThat(jdbc.sql("""
                SELECT r.next_attempt_at >= p.blocked_until AND p.blocked_until > now() + interval '30 seconds'
                FROM reconciliation_runs r JOIN provider_rate_limits p USING (tenant_id,source_id) WHERE r.id=?
                """).param(id).query(Boolean.class).single()).isTrue();
        mvc.perform(post(SYNC, TENANT, source)).andExpect(status().isTooManyRequests());
        worker.runOnce();
        assertThat(calls.get()).isEqualTo(2);
    }

    @ParameterizedTest
    @CsvSource({"503,CRM_UNAVAILABLE", "slow,CRM_TIMEOUT", "504,CRM_TIMEOUT", "invalid-json,CRM_ERROR"})
    void transientFailurePreservesProgressAndResetsOnSuccess(String mode, String code) throws Exception {
        sync();
        sync();
        UUID id = automatic();
        worker.runOnce();
        makeDue(id);
        handler = mode.equals("504") ? exchange -> MockCrmServer.respond(exchange, 504, "{}")
                : MockCrmServer.customerHandler(mode);
        worker.runOnce();
        assertReleased(id, false);
        assertThat(progress(id)).contains(code, "\"consecutiveFailures\":1", "\"runRevision\":1", "RUNNING");
        assertThat(count(id, "reconciliation_scan_pages")).isOne();
        handler = MockCrmServer.customerHandler("normal");
        makeDue(id);
        worker.runOnce();
        assertThat(progress(id)).contains("COMPLETED", "\"consecutiveFailures\":0").doesNotContain("lastErrorCode", "nextAttemptAt");
    }

    @Test
    void exponentialBackoffStopsAtFiveFailures() throws Exception {
        sync();
        UUID id = automatic();
        handler = MockCrmServer.customerHandler("503");
        for (int delay : List.of(5, 10, 20, 40)) {
            worker.runOnce();
            assertReleased(id, false);
            assertThat(jdbc.sql("SELECT round(extract(epoch FROM next_attempt_at-updated_at)) FROM reconciliation_runs WHERE id=?")
                    .param(id).query(Integer.class).single()).isEqualTo(delay);
            makeDue(id);
        }
        worker.runOnce();
        worker.runOnce();
        assertThat(progress(id)).contains("FAILED", "RETRY_EXHAUSTED", "CRM_UNAVAILABLE",
                "\"consecutiveFailures\":5", "\"runRevision\":1");
        assertThat(calls.get()).isEqualTo(6);
        assertReleased(id, true);
        automatic();
    }

    @Test
    void revokedGrantStopsWorkerBeforeHttp() throws Exception {
        sync();
        UUID id = automatic();
        jdbc.sql("UPDATE source_connections SET credential_ref='revoked' WHERE source_id=?").param(source).update();
        worker.runOnce();
        assertThat(calls.get()).isOne();
        assertReleased(id, true);
        assertThat(jdbc.sql("""
                SELECT status='FAILED' AND last_error_code='ACCOUNT_NOT_AUTHORIZED'
                   AND run_revision=1 AND consecutive_failures=1 AND pages_processed=0
                FROM reconciliation_runs WHERE id=?
                """).param(id).query(Boolean.class).single()).isTrue();
        mvc.perform(get(RUN, TENANT, source, id)).andExpect(status().isForbidden());
    }

    @Test
    void permanentAccessFailureAndInvalidTraversalBothReleaseLease() throws Exception {
        sync();
        UUID denied = automatic();
        handler = exchange -> MockCrmServer.respond(exchange, 403, "private detail");
        worker.runOnce();
        assertThat(progress(denied)).contains("FAILED", "PROVIDER_AUTH_FAILED", "\"consecutiveFailures\":1")
                .doesNotContain("private detail");
        assertReleased(denied, true);
        UUID invalid = automatic();
        serve("cursor-002", false, "E1", "E1");
        worker.runOnce();
        assertThat(progress(invalid)).contains("INCONCLUSIVE", "DUPLICATE_EVENT_ID", "\"consecutiveFailures\":0");
        assertReleased(invalid, true);
        assertThat(count(invalid, "reconciliation_scan_pages")).isZero();
    }

    private UUID start() throws Exception {
        int before = calls.get();
        String json = mvc.perform(post(RUNS, TENANT, source)).andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("RUNNING")).andExpect(jsonPath("$.runRevision").value(0))
                .andExpect(jsonPath("$.pagesProcessed").value(0)).andExpect(jsonPath("$.checked").value(0))
                .andReturn().getResponse().getContentAsString();
        assertThat(json).doesNotContain("cursor", "Cursor", TOKEN, "credential");
        assertThat(calls.get()).isEqualTo(before);
        return UUID.fromString(JsonPath.read(json, "$.runId"));
    }

    private ResultActions step(UUID id, int revision) throws Exception {
        return mvc.perform(post(STEP, TENANT, source, id).contentType("application/json")
                .content("{\"expectedRunRevision\":" + revision + "}"));
    }

    private String progress(UUID id) throws Exception {
        return mvc.perform(get(RUN, TENANT, source, id)).andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    private int count(UUID id, String table) {
        return jdbc.sql("SELECT count(*) FROM " + table + " WHERE run_id=?").param(id).query(Integer.class).single();
    }

    private void serve(String cursor, boolean more, String... ids) {
        String items = String.join(",", java.util.Arrays.stream(ids).map(id -> """
                {"changeId":"%s","eventType":"customer.created","customerId":"C1",
                 "name":"Alex","email":"alex@example.com","sourceVersion":1}
                """.formatted(id)).toList());
        handler = exchange -> MockCrmServer.respond(exchange, 200, """
                {"items":[%s],"nextCursor":"%s","hasMore":%s}
                """.formatted(items, cursor, more));
    }

    private String businessRows() {
        return jdbc.sql("""
                SELECT jsonb_build_array(
                    (SELECT jsonb_agg(r ORDER BY id) FROM raw_events r WHERE source_id=:id),
                    (SELECT to_jsonb(p) FROM connector_checkpoints p WHERE source_id=:id),
                    (SELECT to_jsonb(j) FROM connector_sync_jobs j WHERE source_id=:id),
                    (SELECT jsonb_agg(c ORDER BY id) FROM customers c WHERE source_id=:id)
                )::text
                """).param("id", source).query(String.class).single();
    }

    @Test
    void scansOmittedEventInTwoAtomicStepsWithoutBusinessWrites() throws Exception {
        handler = MockCrmServer.customerHandler("omit-102-once");
        sync();
        sync();
        mvc.perform(put(SYNC + "/schedule", TENANT, source).contentType("application/json")
                .content("{\"enabled\":false,\"intervalSeconds\":30}")).andExpect(status().isOk());
        String before = businessRows();
        UUID id = start();
        step(id, 0).andExpect(status().isOk()).andExpect(content().json("""
                {"runId":"%s","status":"RUNNING","targetCheckpointRevision":2,"runRevision":1,
                 "pagesProcessed":1,"checked":2,"matched":1,"missing":1,"conflicts":0}
                """.formatted(id), JsonCompareMode.STRICT));
        verify(receipts).findByExternalIdentities(eq(TENANT), eq(source), anyCollection());
        verify(receipts, never()).findByExternalIdentity(eq(TENANT), eq(source), org.mockito.ArgumentMatchers.anyString());
        mvc.perform(get(ITEMS, TENANT, source, id)).andExpect(jsonPath("$.provisional").value(true));
        assertThat(progress(id)).contains("\"pagesProcessed\":1");
        assertThat(calls.get()).isEqualTo(3);
        step(id, 1).andExpect(status().isOk()).andExpect(content().json("""
                {"runId":"%s","status":"COMPLETED","targetCheckpointRevision":2,"runRevision":2,
                 "pagesProcessed":2,"checked":3,"matched":2,"missing":1,"conflicts":0}
                """.formatted(id), JsonCompareMode.STRICT));
        mvc.perform(get(ITEMS, TENANT, source, id)).andExpect(content().json("""
                {"runId":"%s","status":"COMPLETED","provisional":false,
                 "items":[{"externalEventId":"CRM-EVT-102","outcome":"MISSING","pageNumber":1}]}
                """.formatted(id), JsonCompareMode.STRICT));
        step(id, 2).andExpect(status().isConflict());
        assertThat(calls.get()).isEqualTo(4);
        assertThat(count(id, "reconciliation_scan_pages")).isEqualTo(2);
        assertThat(count(id, "reconciliation_run_events")).isEqualTo(3);
        assertThat(businessRows()).isEqualTo(before);
    }

    @Test
    void rejectsMissingUninitializedAndUnauthorizedRunsWithoutNetworkTraffic() throws Exception {
        mvc.perform(post(RUNS, TENANT, source)).andExpect(status().isConflict());
        assertThat(checkpoints.findCheckpoint(TENANT, source, STREAM)).isEmpty();
        checkpoints.getOrCreateCheckpoint(TENANT, source, STREAM);
        mvc.perform(post(RUNS, TENANT, source)).andExpect(status().isConflict());
        mvc.perform(post(RUNS.replace(STREAM, "order-changes"), TENANT, source)).andExpect(status().isBadRequest());
        mvc.perform(post(RUNS, "other", source)).andExpect(status().isNotFound());
        assertThat(calls.get()).isZero();
        sync();
        UUID id = start();
        var other = register("scan-lab");
        for (String url : List.of(RUN, ITEMS)) {
            mvc.perform(get(url, "other", source, id)).andExpect(status().isNotFound());
            mvc.perform(get(url, TENANT, other, id)).andExpect(status().isNotFound());
        }
        mvc.perform(post(STEP, TENANT, other, id).contentType("application/json")
                .content("{\"expectedRunRevision\":0}")).andExpect(status().isNotFound());
        mvc.perform(post(STEP, "other", source, id).contentType("application/json")
                .content("{\"expectedRunRevision\":0}")).andExpect(status().isNotFound());
        jdbc.sql("UPDATE source_connections SET credential_ref='revoked' WHERE source_id=?").param(source).update();
        step(id, 0).andExpect(status().isForbidden());
        assertThat(calls.get()).isOne();
    }

    @Test
    void liveProgressCannotMoveTargetEvenWhenMoreHistoryIsAvailable() throws Exception {
        sync();
        UUID id = start();
        sync();
        var current = checkpoints.findCheckpoint(TENANT, source, STREAM).orElseThrow();
        assertThat(current.revision()).isEqualTo(2);
        step(id, 0).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.targetCheckpointRevision").value(1))
                .andExpect(jsonPath("$.checked").value(2));
        assertThat(checkpoints.findCheckpoint(TENANT, source, STREAM)).contains(current);
        assertThat(jdbc.sql("SELECT target_cursor FROM reconciliation_runs WHERE id=?")
                .param(id).query(String.class).single()).isEqualTo("cursor-002");
    }

    @Test
    void boundsDiscrepanciesWithAnExclusiveKeyAndMarksRunningResultsProvisional() throws Exception {
        sync();
        UUID id = start();
        serve("opaque +/?", true, "Z", "CRM-EVT-101");
        step(id, 0).andExpect(status().isOk()).andExpect(jsonPath("$.missing").value(1))
                .andExpect(jsonPath("$.conflicts").value(1));
        mvc.perform(get(ITEMS, TENANT, source, id).param("limit", "1"))
                .andExpect(jsonPath("$.provisional").value(true))
                .andExpect(jsonPath("$.nextAfter").value("CRM-EVT-101"))
                .andExpect(jsonPath("$.items[0].outcome").value("CONFLICT"));
        serve("cursor-002", true, "A");
        step(id, 1).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("COMPLETED"));
        mvc.perform(get(ITEMS, TENANT, source, id).param("limit", "1"))
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].pageNumber").value(2))
                .andExpect(jsonPath("$.nextAfter").value("A"));
        mvc.perform(get(ITEMS, TENANT, source, id).param("after", "A").param("limit", "2"))
                .andExpect(jsonPath("$.provisional").value(false)).andExpect(jsonPath("$.nextAfter").doesNotExist())
                .andExpect(jsonPath("$.items[0].externalEventId").value("CRM-EVT-101"))
                .andExpect(jsonPath("$.items[1].externalEventId").value("Z"));
        for (String limit : List.of("-1", "0", "101")) {
            mvc.perform(get(ITEMS, TENANT, source, id).param("limit", limit)).andExpect(status().isBadRequest());
        }
    }

    @Test
    void refusesStaleOrMalformedStepsBeforeSpendingQuota() throws Exception {
        sync();
        UUID id = start();
        for (String value : List.of("null", "\"0\"", "0.5", "-1", "true", "9223372036854775808")) {
            mvc.perform(post(STEP, TENANT, source, id).contentType("application/json")
                    .content("{\"expectedRunRevision\":" + value + "}")).andExpect(status().isBadRequest());
        }
        mvc.perform(post(STEP, TENANT, source, id).contentType("application/json")
                .content("{\"expectedRunRevision\":0,\"cursor\":\"untrusted\"}")).andExpect(status().isBadRequest());
        step(id, 1).andExpect(status().isConflict());
        assertThat(calls.get()).isOne();
    }

    @ParameterizedTest
    @CsvSource({"503,503", "429,429", "slow,504", "invalid-json,502"})
    void providerErrorsKeepCommittedProgressResumable(String mode, int expected) throws Exception {
        sync();
        sync();
        UUID id = start();
        step(id, 0).andExpect(status().isOk());
        String before = progress(id);
        handler = MockCrmServer.customerHandler(mode);
        step(id, 1).andExpect(status().is(expected));
        assertThat(progress(id)).isEqualTo(before);
        assertThat(count(id, "reconciliation_scan_pages")).isOne();
        if (expected == 429) {
            step(id, 1).andExpect(status().isTooManyRequests());
            assertThat(progress(id)).isEqualTo(before);
            jdbc.sql("UPDATE provider_rate_limits SET blocked_until=NULL WHERE source_id=?").param(source).update();
        }
        handler = MockCrmServer.customerHandler("normal");
        step(id, 1).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.matched").value(3));
    }

    @ParameterizedTest
    @ValueSource(strings = {"repeat", "cycle", "duplicate", "same-page"})
    void detectsInvalidTraversalWithoutCountingTheBadPage(String mode) throws Exception {
        sync();
        UUID id = start();
        serve("alpha", true, "E1");
        step(id, 0).andExpect(status().isOk());
        int revision = 1;
        switch (mode) {
            case "repeat" -> serve("alpha", true, "E2");
            case "cycle" -> {
                serve("beta", true, "E2");
                step(id, 1).andExpect(status().isOk());
                revision++;
                serve("alpha", true, "E3");
            }
            case "duplicate" -> serve("cursor-002", false, "E1");
            case "same-page" -> serve("cursor-002", false, "E2", "E2");
        }
        String reason = mode.equals("repeat") || mode.equals("cycle") ? "CURSOR_CYCLE" : "DUPLICATE_EVENT_ID";
        step(id, revision).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("INCONCLUSIVE"))
                .andExpect(jsonPath("$.reason").value(reason)).andExpect(jsonPath("$.runRevision").value(revision + 1))
                .andExpect(jsonPath("$.pagesProcessed").value(revision));
        assertThat(count(id, "reconciliation_scan_pages")).isEqualTo(revision);
        assertThat(count(id, "reconciliation_run_events")).isEqualTo(revision);
        mvc.perform(get(ITEMS, TENANT, source, id)).andExpect(jsonPath("$.provisional").value(true));
        step(id, revision + 1).andExpect(status().isConflict());
    }

    @Test
    void stopsAfterLastValidPageWhenHistoryEndsEarlyOrBudgetIsExhausted() throws Exception {
        sync();
        UUID id = start();
        serve("other", false, "A");
        step(id, 0).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("INCONCLUSIVE"))
                .andExpect(jsonPath("$.reason").value("END_OF_HISTORY")).andExpect(jsonPath("$.checked").value(1));
        UUID budget = start();
        for (int i = 0; i < 3; i++) {
            serve("opaque-" + i, true);
            step(budget, i).andExpect(status().isOk()).andExpect(jsonPath("$.pagesProcessed").value(i + 1));
        }
        assertThat(progress(budget)).contains("INCONCLUSIVE", "PAGE_LIMIT_REACHED");
        assertThat(count(budget, "reconciliation_run_events")).isZero();
        step(budget, 3).andExpect(status().isConflict());
    }

    @Test
    void twoCompetingStepsFetchOutsideTransactionsAndCommitExactlyOnce() throws Exception {
        sync();
        sync();
        UUID id = start();
        var fetching = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        handler = exchange -> {
            fetching.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("Test timed out");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
            MockCrmServer.handle(exchange, "normal");
        };

        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> step(id, 0).andReturn().getResponse().getStatus());
            var second = executor.submit(() -> step(id, 0).andReturn().getResponse().getStatus());
            try {
                assertThat(fetching.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(pool.getHikariPoolMXBean().getActiveConnections()).isZero();
            } finally {
                release.countDown();
            }
            assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(200, 409);
        }
        assertThat(count(id, "reconciliation_scan_pages")).isOne();
        assertThat(count(id, "reconciliation_run_events")).isEqualTo(2);
        assertThat(progress(id)).contains("\"runRevision\":1");
        step(id, 0).andExpect(status().isConflict());
        assertThat(calls.get()).isEqualTo(4);
    }

    @Test
    void databaseFailureAfterObservationInsertsRollsBackTheEntireStep() throws Exception {
        sync();
        UUID id = start();
        String before = progress(id);
        jdbc.sql("ALTER TABLE reconciliation_runs ADD CONSTRAINT test_block_progress CHECK (run_revision=0)").update();
        try {
            assertThatThrownBy(() -> step(id, 0)).hasCauseInstanceOf(DataIntegrityViolationException.class);
            assertThat(progress(id)).isEqualTo(before);
            assertThat(count(id, "reconciliation_scan_pages")).isZero();
            assertThat(count(id, "reconciliation_run_events")).isZero();
        } finally {
            jdbc.sql("ALTER TABLE reconciliation_runs DROP CONSTRAINT test_block_progress").update();
        }
        step(id, 0).andExpect(status().isOk()).andExpect(jsonPath("$.matched").value(2));
    }
}
