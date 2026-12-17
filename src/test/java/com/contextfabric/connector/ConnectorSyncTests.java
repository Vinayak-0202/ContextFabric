package com.contextfabric.connector;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.context.ContextQueryService;
import com.contextfabric.identity.CreateCanonicalCustomerRequest;
import com.contextfabric.identity.IdentityService;
import com.contextfabric.processing.EventWorker;
import com.contextfabric.source.RegisterSourceRequest;
import com.contextfabric.source.SourceService;
import com.contextfabric.source.SourceType;
import com.contextfabric.tenant.CreateTenantRequest;
import com.contextfabric.tenant.TenantService;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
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
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "contextfabric.processing.enabled=false",
        "contextfabric.crm.page-size=3",
        "contextfabric.crm.request-timeout=2s"
})
@AutoConfigureMockMvc
@Import(PostgresTestConfiguration.class)
class ConnectorSyncTests {

    private static final String STREAM = "customer-changes";
    private static final String URL = "/api/v1/tenants/{tenant}/sources/{source}/sync/customer-changes";
    private static final HttpServer CRM = startCrm();
    private static volatile HttpHandler handler;

    @Autowired private MockMvc mvc;
    @Autowired private JdbcClient jdbc;
    @Autowired private TenantService tenants;
    @Autowired private SourceService sources;
    @Autowired private CheckpointRepository checkpoints;
    @Autowired private EventWorker worker;
    @Autowired private IdentityService identities;
    @Autowired private ContextQueryService context;

    private String tenant;
    private UUID source;

    private static HttpServer startCrm() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext(MockCrmServer.PATH, exchange -> handler.handle(exchange));
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.start();
            return server;
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
    }

    @DynamicPropertySource
    static void configureCrm(DynamicPropertyRegistry properties) {
        properties.add("contextfabric.crm.base-url", () -> "http://127.0.0.1:" + CRM.getAddress().getPort() + "/mock-crm");
    }

    @BeforeEach
    void setUp() {
        tenant = tenants.create(new CreateTenantRequest("CRM test")).id();
        source = sources.register(tenant, new RegisterSourceRequest("CRM", SourceType.REST)).id();
        handler = exchange -> MockCrmServer.handle(exchange, "normal");
    }

    @AfterEach
    void cleanUp() {
        for (String table : List.of("connector_checkpoints", "customer_identity_mappings", "canonical_customers",
                "customers", "raw_events", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id = :tenant").param("tenant", tenant).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id = :tenant").param("tenant", tenant).update();
    }

    @AfterAll
    static void stopCrm() {
        CRM.stop(0);
    }

    @Test
    void fetchesOnePagePerCallAndPreservesMappingWhenTheWorkerAppliesVersionTwo() throws Exception {
        String cursor = "opaque +&=/?:%#é";
        String first = page(cursor, true, change("E1", "C1", 1), change("E2", "C2", 1));
        String second = page("end", false, change("E3", "C1", 2));
        handler = exchange -> {
            String query = exchange.getRequestURI().getRawQuery();
            if ("limit=3".equals(query)) {
                MockCrmServer.respond(exchange, 200, first);
            } else if (query.endsWith("&limit=3") && query.split("&").length == 2
                    && URLDecoder.decode(query.split("&")[0], StandardCharsets.UTF_8).equals("cursor=" + cursor)) {
                MockCrmServer.respond(exchange, 200, second);
            } else if ("cursor=end&limit=3".equals(query)) {
                MockCrmServer.respond(exchange, 200, page("end", false));
            } else {
                MockCrmServer.respond(exchange, 400, "{}");
            }
        };

        sync().andExpect(status().isOk()).andExpect(jsonPath("$.stream").value(STREAM))
                .andExpect(jsonPath("$.fetched").value(2)).andExpect(jsonPath("$.inserted").value(2))
                .andExpect(jsonPath("$.duplicates").value(0)).andExpect(jsonPath("$.hasMore").value(true))
                .andExpect(jsonPath("$.checkpointRevision").value(1));
        assertThat(checkpoint().cursorValue()).isEqualTo(cursor);
        assertThat(eventIds()).containsExactly("E1", "E2");
        assertThat(jdbc.sql("SELECT count(*) FROM customers WHERE tenant_id = :tenant")
                .param("tenant", tenant).query(Long.class).single()).isZero();
        worker.runOnce();
        worker.runOnce();
        UUID customerId = jdbc.sql("SELECT id FROM customers WHERE tenant_id = :tenant AND external_customer_id = 'C1'")
                .param("tenant", tenant).query(UUID.class).single();
        UUID canonicalId = identities.create(tenant, new CreateCanonicalCustomerRequest(customerId, "CRM-CASE")).customer().id();
        var original = context.getContext(tenant, canonicalId).identities().getFirst();

        sync().andExpect(status().isOk()).andExpect(jsonPath("$.fetched").value(1))
                .andExpect(jsonPath("$.inserted").value(1)).andExpect(jsonPath("$.hasMore").value(false))
                .andExpect(jsonPath("$.checkpointRevision").value(2));
        assertThat(checkpoint().cursorValue()).isEqualTo("end");
        worker.runOnce();
        var updated = context.getContext(tenant, canonicalId).identities().getFirst();
        assertThat(updated.sourceCustomerId()).isEqualTo(customerId);
        assertThat(updated.linkedAt()).isEqualTo(original.linkedAt());
        assertThat(updated.lastEventId()).isNotEqualTo(original.lastEventId());
        assertThat(updated.sourceVersion()).isEqualTo(2);
        assertThat(updated.email()).isEqualTo("v2@example.com");

        sync().andExpect(status().isOk()).andExpect(jsonPath("$.fetched").value(0))
                .andExpect(jsonPath("$.inserted").value(0)).andExpect(jsonPath("$.duplicates").value(0))
                .andExpect(jsonPath("$.hasMore").value(false)).andExpect(jsonPath("$.checkpointRevision").value(3));
        assertThat(checkpoint().cursorValue()).isEqualTo("end");
        assertThat(eventIds()).containsExactly("E1", "E2", "E3");
    }

    @Test
    void replayCountsExistingReceiptsAndKeepsIndependentCheckpoints() throws Exception {
        String response = page("end", false, change("E1", "C1", 1), change("E2", "C2", 1));
        handler = exchange -> MockCrmServer.respond(exchange, 200, response);
        sync().andExpect(status().isOk());
        sync().andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(0))
                .andExpect(jsonPath("$.duplicates").value(2));
        assertThat(eventIds()).containsExactly("E1", "E2");
        assertThat(checkpoints.getOrCreateCheckpoint(tenant, source, "orders").revision()).isZero();
        UUID other = sources.register(tenant, new RegisterSourceRequest("Other", SourceType.REST)).id();
        mvc.perform(post(URL, tenant, other)).andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(2));
        assertThat(checkpoints.findCheckpoint(tenant, other, STREAM).orElseThrow().revision()).isEqualTo(1);
        assertThat(checkpoint().revision()).isEqualTo(2);
    }

    @Test
    void conflictInMiddleRollsBackFirstEventAndPreservesOriginalReceiptAndCursor() throws Exception {
        handler = exchange -> MockCrmServer.respond(exchange, 200, page("before", true, change("E2", "C2", 1)));
        sync().andExpect(status().isOk());
        ConnectorCheckpoint before = checkpoint();
        String existing = storedEvent();
        handler = exchange -> MockCrmServer.respond(exchange, 200, page("after", false,
                change("E1", "C1", 1), change("E2", "C2", 2), change("E3", "C3", 1)));

        sync().andExpect(status().isConflict()).andExpect(jsonPath("$.detail").isString());

        assertThat(eventIds()).containsExactly("E2");
        assertThat(storedEvent()).isEqualTo(existing);
        assertThat(checkpoint()).isEqualTo(before);
    }

    @ParameterizedTest
    @CsvSource({"429,429", "503,503", "slow,504", "invalid-json,502"})
    void providerFailureLeavesExistingCheckpointAndReceiptsIntact(String mode, int expected) throws Exception {
        sync().andExpect(status().isOk());
        ConnectorCheckpoint before = checkpoint();
        List<String> events = eventIds();
        AtomicInteger calls = new AtomicInteger();
        handler = exchange -> {
            calls.incrementAndGet();
            MockCrmServer.handle(exchange, mode);
        };

        sync().andExpect(status().is(expected)).andExpect(jsonPath("$.detail").isString());

        assertThat(calls.get()).isOne();
        assertThat(checkpoint()).isEqualTo(before);
        assertThat(eventIds()).isEqualTo(events);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "{}", "{\"items\":[],\"nextCursor\":12,\"hasMore\":false}",
            "{\"items\":[],\"nextCursor\":\"end\",\"hasMore\":\"false\"}", "null", "[]"})
    void rejectsMalformedPages(String response) throws Exception {
        handler = exchange -> MockCrmServer.respond(exchange, 200, response);
        sync().andExpect(status().isBadGateway());
        assertInitialCheckpoint();
    }

    @Test
    void rejectsInvalidMappedEventsBeforeAcceptingAnyOfThePage() throws Exception {
        String valid = change("E1", "C1", 1);
        for (String invalid : List.of(change(" ", "C2", 1), change("x".repeat(201), "C2", 1),
                change("E2", "C2", 0), valid.replace("customer.created", "ticket.created"),
                valid.replace("\"sourceVersion\":1", "\"sourceVersion\":\"1\""))) {
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("end", false, valid, invalid));
            sync().andExpect(status().isBadGateway());
            assertInitialCheckpoint();
        }
    }

    @Test
    void rejectsWrongTenantAndWebhookBeforeContactingCrm() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        handler = exchange -> {
            requests.incrementAndGet();
            MockCrmServer.respond(exchange, 503, "{}");
        };
        String other = UUID.randomUUID().toString();
        UUID webhook = sources.register(tenant, new RegisterSourceRequest("Webhook", SourceType.WEBHOOK)).id();

        mvc.perform(post(URL, other, source)).andExpect(status().isNotFound());
        mvc.perform(post(URL, tenant, webhook)).andExpect(status().isBadRequest());
        assertThat(requests.get()).isZero();
        assertThat(checkpoints.findCheckpoint(other, source, STREAM)).isEmpty();
        assertThat(checkpoints.findCheckpoint(tenant, webhook, STREAM)).isEmpty();
    }

    @Test
    void concurrentSyncsRejectTheStaleWriterAndRollBackItsDistinctEvent() throws Exception {
        CountDownLatch bothFetched = new CountDownLatch(2);
        AtomicInteger number = new AtomicInteger();
        handler = exchange -> {
            int call = number.incrementAndGet();
            bothFetched.countDown();
            try {
                if (!bothFetched.await(5, TimeUnit.SECONDS)) {
                    MockCrmServer.respond(exchange, 503, "{}");
                    return;
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                exchange.close();
                return;
            }
            String id = "E" + call;
            MockCrmServer.respond(exchange, 200, page(id, false, change(id, "C1", 1)));
        };
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> sync().andReturn().getResponse().getStatus());
            var second = executor.submit(() -> sync().andReturn().getResponse().getStatus());
            assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(200, 409);
        }
        assertThat(checkpoint().revision()).isOne();
        assertThat(eventIds()).containsExactly(checkpoint().cursorValue());
    }

    private ResultActions sync() throws Exception {
        return mvc.perform(post(URL, tenant, source));
    }

    private ConnectorCheckpoint checkpoint() {
        return checkpoints.findCheckpoint(tenant, source, STREAM).orElseThrow();
    }

    private void assertInitialCheckpoint() {
        assertThat(checkpoint()).isEqualTo(new ConnectorCheckpoint(tenant, source, STREAM, null, 0));
        assertThat(eventIds()).isEmpty();
    }

    private List<String> eventIds() {
        return jdbc.sql("""
                SELECT external_event_id FROM raw_events
                WHERE tenant_id = :tenant AND source_id = :source ORDER BY external_event_id
                """).param("tenant", tenant).param("source", source).query(String.class).list();
    }

    private String storedEvent() {
        return jdbc.sql("SELECT row_to_json(r)::text FROM raw_events r WHERE tenant_id = :tenant")
                .param("tenant", tenant).query(String.class).single();
    }

    private static String page(String cursor, boolean hasMore, String... changes) {
        return """
                {"items":[%s],"nextCursor":"%s","hasMore":%s}
                """.formatted(String.join(",", changes), cursor, hasMore);
    }

    private static String change(String eventId, String customerId, int version) {
        return """
                {"changeId":"%s","eventType":"%s","customerId":"%s","name":"Alex",
                 "email":"v%d@example.com","sourceVersion":%d}
                """.formatted(eventId, version == 1 ? "customer.created" : "customer.updated", customerId, version, version);
    }
}
