package com.contextfabric.connector;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.connection.SourceConnectionRepository;
import com.contextfabric.connector.ratelimit.ProviderRateLimiter;
import com.contextfabric.connector.scheduling.ConnectorRetryPolicy;
import com.contextfabric.connector.scheduling.ConnectorSyncClaim;
import com.contextfabric.connector.scheduling.ConnectorSyncJob;
import com.contextfabric.connector.scheduling.ConnectorSyncJobRepository;
import com.contextfabric.connector.scheduling.ConnectorSyncJobRunner;
import com.contextfabric.connector.scheduling.ConnectorSyncScheduler;
import com.contextfabric.connector.scheduling.ScheduledSyncPageWriter;
import com.contextfabric.connector.scheduling.StaleSyncLeaseException;
import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.context.ContextQueryService;
import com.contextfabric.identity.CreateCanonicalCustomerRequest;
import com.contextfabric.identity.IdentityService;
import com.contextfabric.order.OrderStatus;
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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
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
    private static final String ORDERS = "order-changes";
    private static final String SOURCES = "/api/v1/tenants/{tenant}/sources";
    private static final String CONNECTION = SOURCES + "/{source}/connection";
    private static final String SYNC = SOURCES + "/{source}/sync/";
    private static final String URL = SYNC + STREAM;
    private static final String ORDER_URL = SYNC + ORDERS;
    private static final String RETAIL = UUID.randomUUID().toString();
    private static final String SHOP = UUID.randomUUID().toString();
    private static final Map<String, String> TOKENS = Map.of(
            "retail-001", UUID.randomUUID().toString(),
            "shop-002", UUID.randomUUID().toString(),
            "other", UUID.randomUUID().toString());
    private static volatile String retailToken;
    private static final HttpServer CRM = startCrm();
    private static volatile HttpHandler handler;
    private static volatile HttpHandler orderHandler;

    @Autowired private MockMvc mvc;
    @Autowired private JdbcClient jdbc;
    @Autowired private SourceService sources;
    @Autowired private CheckpointRepository checkpoints;
    @Autowired private EventWorker worker;
    @Autowired private IdentityService identities;
    @Autowired private ContextQueryService context;
    @Autowired private ConnectorStreamRegistry registry;
    @Autowired private SourceConnectionRepository connections;
    @Autowired private ProviderRateLimiter limiter;

    private String tenant;
    private UUID source;

    private static HttpServer startCrm() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext(MockCrmServer.PATH, MockCrmServer.authenticated(TOKENS, exchange -> handler.handle(exchange)));
            server.createContext(MockCrmServer.ORDER_PATH, MockCrmServer.authenticated(TOKENS, exchange -> orderHandler.handle(exchange)));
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
        grant(properties, "retail-001", RETAIL, "test-retail", "customer-changes,order-changes");
        grant(properties, "shop-002", SHOP, "test-shop", "customer-changes,future-stream");
        grant(properties, "other", RETAIL, "test-other", "customer-changes");
        properties.add("CF_PROVIDER_TOKEN_TEST_RETAIL", () -> retailToken);
        properties.add("CF_PROVIDER_TOKEN_TEST_SHOP", () -> TOKENS.get("shop-002"));
        properties.add("CF_PROVIDER_TOKEN_TEST_OTHER", () -> TOKENS.get("other"));
    }

    private static void grant(DynamicPropertyRegistry properties, String account, String tenant,
                              String ref, String streams) {
        String prefix = "contextfabric.mock-crm.accounts." + account + ".";
        properties.add(prefix + "tenant-id", () -> tenant);
        properties.add(prefix + "credential-ref", () -> ref);
        properties.add(prefix + "streams", () -> streams);
    }

    private UUID registerRest(String account) {
        return sources.register(tenant, new RegisterSourceRequest("CRM", SourceType.REST,
                new RegisterSourceRequest.Connection("MOCK_CRM", account))).id();
    }

    @BeforeEach
    void setUp() {
        tenant = RETAIL;
        retailToken = TOKENS.get("retail-001");
        jdbc.sql("INSERT INTO tenants(id, name) VALUES (?, 'RetailCo'), (?, 'ShopCo')")
                .param(RETAIL).param(SHOP).update();
        source = registerRest("retail-001");
        handler = exchange -> MockCrmServer.handle(exchange, "normal");
        orderHandler = exchange -> MockCrmServer.handle(exchange, "normal");
    }

    @AfterEach
    void cleanUp() {
        for (String table : List.of("connector_sync_jobs", "connector_checkpoints", "customer_identity_mappings", "canonical_customers",
                "customers", "orders", "raw_events", "provider_rate_limits", "source_connections", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id IN (?, ?)").param(RETAIL).param(SHOP).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id IN (?, ?)").param(RETAIL).param(SHOP).update();
    }

    @AfterAll
    static void stopCrm() {
        CRM.stop(0);
    }

    @Test
    void twentyConcurrentAcquisitionsShareExactlyThreeTokens() throws Exception {
        seedBucket(3);
        var connection = connections.find(tenant, source).orElseThrow();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1);
            Callable<Boolean> acquire = () -> {
                start.await();
                return limiter.acquire(connection).allowed();
            };
            var attempts = Stream.generate(() -> pool.submit(acquire)).limit(20).toList();
            start.countDown();
            int granted = 0;
            for (var attempt : attempts) {
                if (attempt.get(15, TimeUnit.SECONDS)) {
                    granted++;
                }
            }
            assertThat(granted).isEqualTo(3);
        }
        assertThat(tokens()).isBetween(BigDecimal.ZERO, BigDecimal.ONE);
    }

    @Test
    void providerCooldownIsDurableAcrossStreamsAndDoesNotBlockAnotherTenant() throws Exception {
        UUID shop = registerShop();
        handler = exchange -> {
            exchange.getResponseHeaders().set("Retry-After", "120");
            MockCrmServer.respond(exchange, 429, "{}");
        };
        var response = sync().andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "120"))
                .andExpect(jsonPath("$.title").value("Provider rate limit exceeded"))
                .andExpect(jsonPath("$.status").value(429))
                .andExpect(jsonPath("$.errorCode").value("ACCOUNT_RATE_LIMITED"))
                .andExpect(jsonPath("$.retryAfterSeconds").value(120))
                .andReturn().getResponse();
        assertThat(response.getContentType()).startsWith("application/problem+json");
        var connection = connections.find(tenant, source).orElseThrow();
        var before = limiter.acquire(connection);
        assertThat(before.allowed()).isFalse();
        assertThat(limiter.recordProviderLimit(connection, "5").eligibleAt()).isEqualTo(before.eligibleAt());
        assertThat(limiter.recordProviderLimit(connection, "300").eligibleAt()).isAfter(before.eligibleAt());
        AtomicInteger calls = new AtomicInteger();
        orderHandler = exchange -> {
            calls.incrementAndGet();
            MockCrmServer.respond(exchange, 503, "{}");
        };
        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isTooManyRequests());
        assertThat(calls.get()).isZero();
        assertThat(orderCheckpoint().revision()).isZero();
        assertInitialCheckpoint();
        handler = exchange -> MockCrmServer.handle(exchange, "normal");
        mvc.perform(post(URL, SHOP, shop)).andExpect(status().isOk());
    }

    @Test
    void credentialFailureCostsNothingAndHttpFailureConsumesTheCommittedPermit() throws Exception {
        seedBucket(1);
        retailToken = "";
        sync().andExpect(status().isServiceUnavailable());
        assertThat(tokens()).isEqualByComparingTo("1");
        retailToken = TOKENS.get("retail-001");
        AtomicInteger calls = new AtomicInteger();
        handler = exchange -> {
            // The provider must be able to lock the row before returning its HTTP response.
            var balance = jdbc.sql("SELECT tokens FROM provider_rate_limits WHERE source_id = ? FOR UPDATE NOWAIT")
                    .param(source).query(BigDecimal.class).single();
            calls.incrementAndGet();
            MockCrmServer.respond(exchange, balance.signum() == 0 ? 503 : 400, "{}");
        };
        sync().andExpect(status().isServiceUnavailable());
        assertThat(tokens()).isEqualByComparingTo("0");
        var response = sync().andExpect(status().isTooManyRequests()).andReturn().getResponse();
        int retry = Integer.parseInt(response.getHeader("Retry-After"));
        assertThat(retry).isBetween(1, 1000);
        assertThat((Integer) JsonPath.read(response.getContentAsString(), "$.retryAfterSeconds")).isEqualTo(retry);
        assertThat(calls.get()).isOne();
        assertInitialCheckpoint();
    }

    private void seedBucket(int capacity) {
        jdbc.sql("""
                INSERT INTO provider_rate_limits (tenant_id, source_id, capacity, refill_per_second, tokens)
                VALUES (?, ?, ?, 0.001, ?)
                """).param(tenant).param(source).param(capacity).param(capacity).update();
    }

    private BigDecimal tokens() {
        return jdbc.sql("SELECT tokens FROM provider_rate_limits WHERE source_id = ?")
                .param(source).query(BigDecimal.class).single();
    }

    @Test
    void bindsOnlyApprovedAccountsAndRollsBackTheSourceOnDuplicate() throws Exception {
        int before = sources.list(tenant).size();
        registerAccount(tenant, "retail-001").andExpect(status().isConflict());
        registerAccount(tenant, "shop-002").andExpect(status().isForbidden());
        registerAccount(SHOP, "retail-001").andExpect(status().isForbidden());
        registerAccount(tenant, "unknown").andExpect(status().isForbidden());
        assertThat(sources.list(tenant)).hasSize(before);
        assertThat(sources.list(SHOP)).isEmpty();
        mvc.perform(get(CONNECTION, SHOP, source)).andExpect(status().isNotFound());
        mvc.perform(get(CONNECTION, tenant, UUID.randomUUID())).andExpect(status().isNotFound());
        String body = mvc.perform(get(CONNECTION, tenant, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.sourceId").value(source.toString()))
                .andExpect(jsonPath("$.providerCode").value("MOCK_CRM"))
                .andExpect(jsonPath("$.providerAccountId").value("retail-001"))
                .andExpect(jsonPath("$.supportedStreams.length()").value(2))
                .andReturn().getResponse().getContentAsString();
        assertThat(body).doesNotContain("credentialRef", "test-retail", retailToken);
        assertThat(jdbc.sql("SELECT credential_ref FROM source_connections WHERE tenant_id=? AND source_id=?")
                .param(tenant).param(source).query(String.class).single()).isEqualTo("test-retail");
    }

    private ResultActions registerAccount(String owner, String account) throws Exception {
        return mvc.perform(post(SOURCES, owner).contentType("application/json").content("""
                {"name":"Commerce","type":"REST","connection":{"providerCode":"MOCK_CRM","accountId":"%s"}}
                """.formatted(account)));
    }

    @Test
    void rejectsCallerSuppliedConnectionSettingsAndNonRestBindings() throws Exception {
        String request = """
                {"name":"Commerce","type":"REST","connection":{"providerCode":"MOCK_CRM","accountId":"shop-002"}}
                """;
        for (var invalid : List.of(request.replace("REST", "WEBHOOK"),
                request.replace("shop-002", "shop/002"),
                request.replace("\"accountId\"", "\"apiToken\":\"untrusted\",\"accountId\""),
                request.replace("\"accountId\"", "\"credentialRef\":\"test-retail\",\"accountId\""),
                request.replace("\"accountId\"", "\"url\":\"http://localhost\",\"accountId\""),
                request.replace("\"name\"", "\"baseUrl\":\"http://localhost\",\"name\""))) {
            mvc.perform(post(SOURCES, SHOP).contentType("application/json").content(invalid))
                    .andExpect(status().isBadRequest());
        }
        assertThat(sources.list(SHOP)).isEmpty();
    }

    @Test
    void unboundRestSourceAllowsMetadataButRejectsAllConnectorOperations() throws Exception {
        UUID unbound = sources.register(tenant, new RegisterSourceRequest("Manual", SourceType.REST)).id();
        mvc.perform(get(SOURCES + "/{source}", tenant, unbound)).andExpect(status().isOk());
        mvc.perform(get(CONNECTION, tenant, unbound)).andExpect(status().isConflict());
        mvc.perform(get(SYNC + "streams", tenant, unbound)).andExpect(status().isConflict());
        mvc.perform(post(URL, tenant, unbound)).andExpect(status().isConflict());
        mvc.perform(get(URL + "/schedule", tenant, unbound)).andExpect(status().isConflict());
        mvc.perform(put(URL + "/schedule", tenant, unbound).contentType("application/json")
                .content("{\"enabled\":true,\"intervalSeconds\":30}")).andExpect(status().isConflict());
        assertThat(checkpoints.findCheckpoint(tenant, unbound, STREAM)).isEmpty();
    }

    private UUID registerShop() throws Exception {
        String response = registerAccount(SHOP, "shop-002").andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();
        assertThat(response).doesNotContain("credentialRef", TOKENS.get("shop-002"));
        return UUID.fromString(JsonPath.read(response, "$.id"));
    }

    @Test
    void sameExternalIdsProduceDistinctCustomersAndAccountScopedCapabilities() throws Exception {
        UUID shop = registerShop();
        mvc.perform(get(SYNC + "streams", SHOP, shop)).andExpect(status().isOk())
                .andExpect(jsonPath("$.supportedStreams.length()").value(1))
                .andExpect(jsonPath("$.supportedStreams[0]").value(STREAM));
        AtomicInteger requests = new AtomicInteger();
        orderHandler = exchange -> {
            requests.incrementAndGet();
            MockCrmServer.respond(exchange, 503, "{}");
        };
        mvc.perform(post(ORDER_URL, SHOP, shop)).andExpect(status().isBadRequest());
        mvc.perform(put(ORDER_URL + "/schedule", SHOP, shop).contentType("application/json")
                .content("{\"enabled\":true,\"intervalSeconds\":15}")).andExpect(status().isBadRequest());
        assertThat(requests.get()).isZero();
        assertThat(checkpoints.findCheckpoint(SHOP, shop, ORDERS)).isEmpty();
        assertThat(jdbc.sql("SELECT count(*) FROM connector_sync_jobs WHERE source_id=?")
                .param(shop).query(Long.class).single()).isZero();
        sync().andExpect(status().isOk());
        mvc.perform(post(URL, SHOP, shop)).andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(1));
        for (int i = 0; i < 4; i++) {
            worker.runOnce();
        }
        String sql = "SELECT name FROM customers WHERE tenant_id=? AND source_id=? AND external_customer_id='CUS-101'";
        assertThat(jdbc.sql(sql).param(tenant).param(source).query(String.class).single()).isEqualTo("Alex Johnson");
        assertThat(jdbc.sql(sql).param(SHOP).param(shop).query(String.class).single()).isEqualTo("Sam Wilson");
        assertThat(checkpoints.findCheckpoint(SHOP, shop, STREAM).orElseThrow().cursorValue()).isEqualTo("shop-cursor-001");
        assertThat(checkpoint().cursorValue()).isEqualTo("cursor-003");
    }

    @Test
    void clientDoesNotFollowProviderRedirects() throws Exception {
        AtomicInteger followed = new AtomicInteger();
        handler = exchange -> {
            exchange.getResponseHeaders().set("Location", MockCrmServer.ORDER_PATH);
            MockCrmServer.respond(exchange, 302, "{}");
        };
        orderHandler = exchange -> {
            followed.incrementAndGet();
            MockCrmServer.respond(exchange, 200, page("bad", false));
        };
        sync().andExpect(status().isBadGateway());
        assertThat(followed.get()).isZero();
        assertInitialCheckpoint();
    }

    @Test
    void discoversOnlyRegisteredStreamsAndRejectsDuplicates() throws Exception {
        mvc.perform(get(SYNC + "streams", tenant, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.supportedStreams.length()").value(2))
                .andExpect(jsonPath("$.supportedStreams[0]").value(STREAM))
                .andExpect(jsonPath("$.supportedStreams[1]").value(ORDERS));
        var customer = registry.resolve("MOCK_CRM", STREAM);
        assertThatThrownBy(() -> new ConnectorStreamRegistry(List.of(customer, customer)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining(STREAM);
        assertThatThrownBy(() -> registry.registeredStreamNames().clear()).isInstanceOf(UnsupportedOperationException.class);

        UUID webhook = sources.register(tenant, new RegisterSourceRequest("Push", SourceType.WEBHOOK)).id();
        mvc.perform(get(SYNC + "streams", "another", source)).andExpect(status().isNotFound());
        mvc.perform(get(SYNC + "streams", tenant, webhook)).andExpect(status().isBadRequest());
        mvc.perform(post(ORDER_URL, tenant, webhook)).andExpect(status().isBadRequest());
        mvc.perform(post(ORDER_URL, "another", source)).andExpect(status().isNotFound());
    }

    @Test
    void unsupportedStreamNeverCreatesWorkOrCallsProvider() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        handler = orderHandler = exchange -> {
            calls.incrementAndGet();
            MockCrmServer.respond(exchange, 503, "{}");
        };
        String unknown = SYNC + "ticket-changes";
        mvc.perform(post(unknown, tenant, source)).andExpect(status().isBadRequest());
        mvc.perform(get(unknown + "/schedule", tenant, source)).andExpect(status().isBadRequest());
        mvc.perform(put(unknown + "/schedule", tenant, source).contentType("application/json")
                .content("{\"enabled\":true,\"intervalSeconds\":15}")).andExpect(status().isBadRequest());
        assertThat(calls.get()).isZero();
        assertThat(checkpoints.findCheckpoint(tenant, source, "ticket-changes")).isEmpty();
        assertThat(jdbc.sql("SELECT count(*) FROM connector_sync_jobs WHERE source_id = ?")
                .param(source).query(Long.class).single()).isZero();
    }

    @Test
    void orderArrivingFirstAppearsAfterCustomerLinkAndUpdatesInPlace() throws Exception {
        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.stream").value(ORDERS)).andExpect(jsonPath("$.inserted").value(1))
                .andExpect(jsonPath("$.hasMore").value(false));
        worker.runOnce();
        UUID order = jdbc.sql("SELECT id FROM orders WHERE source_id = ?").param(source).query(UUID.class).single();
        assertThat(checkpoints.findCheckpoint(tenant, source, STREAM)).isEmpty();
        assertThat(orderCheckpoint().cursorValue()).isEqualTo("order-cursor-001");
        sync().andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(3));
        for (int i = 0; i < 3; i++) {
            worker.runOnce();
        }
        UUID customer = jdbc.sql("SELECT id FROM customers WHERE source_id = ? AND external_customer_id = 'CUS-101'")
                .param(source).query(UUID.class).single();
        UUID canonical = identities.create(tenant, new CreateCanonicalCustomerRequest(customer, "ORDER-LINK"))
                .customer().id();
        var created = context.getContext(tenant, canonical).orders().getFirst();
        assertThat(created.id()).isEqualTo(order);
        assertThat(created.externalOrderId()).isEqualTo("ORD-501");
        assertThat(created.sourceId()).isEqualTo(source);
        assertThat(created.externalCustomerId()).isEqualTo("CUS-101");
        assertThat(created.amountMinor()).isEqualTo(149900);
        assertThat(created.currency()).isEqualTo("INR");
        assertThat(created.status()).isEqualTo(OrderStatus.CREATED);

        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.checkpointRevision").value(2));
        worker.runOnce();
        var updated = context.getContext(tenant, canonical).orders().getFirst();
        assertThat(updated.id()).isEqualTo(order);
        assertThat(updated.sourceVersion()).isEqualTo(2);
        assertThat(updated.status()).isEqualTo(OrderStatus.PAID);
        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.fetched").value(0));
        assertThat(orderCheckpoint()).isEqualTo(new ConnectorCheckpoint(tenant, source, ORDERS, "order-cursor-002", 3));
        assertThat(checkpoint()).isEqualTo(new ConnectorCheckpoint(tenant, source, STREAM, "cursor-003", 1));
        assertThat(eventIds()).containsExactly("CRM-EVT-101", "CRM-EVT-102", "CRM-EVT-103", "ORDER-EVT-101", "ORDER-EVT-102");
    }

    private static final String ORDER_CHANGE = """
            {"changeId":"O1","eventType":"order.created","orderId":"ORD-1","customerId":"C1",
             "amountMinor":100,"currency":"USD","status":"CREATED","sourceVersion":1}
            """;

    @Test
    void rejectsEntireOrderPageWhenAnyChangeIsInvalid() throws Exception {
        for (String invalid : List.of(ORDER_CHANGE.replace("100", "\"100\""), ORDER_CHANGE.replace("100", "-1"),
                ORDER_CHANGE.replace("CREATED", "OPEN"), ORDER_CHANGE.replace("order.created", "customer.created"),
                ORDER_CHANGE.replace("\"sourceVersion\":1", "\"sourceVersion\":0"),
                ORDER_CHANGE.replace("\"currency\":\"USD\",", ""), ORDER_CHANGE.replace("O1", " "))) {
            orderHandler = exchange -> MockCrmServer.respond(exchange, 200, page("bad", false, ORDER_CHANGE, invalid));
            mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isBadGateway());
            assertThat(orderCheckpoint().revision()).isZero();
            assertThat(eventIds()).isEmpty();
        }
    }

    @Test
    void replayIsIdempotentButCrossStreamEventIdCollisionRollsBackTheOrderPage() throws Exception {
        sync().andExpect(status().isOk());
        orderHandler = exchange -> MockCrmServer.respond(exchange, 200, page("paid", false, ORDER_CHANGE));
        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isOk());
        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isOk())
                .andExpect(jsonPath("$.duplicates").value(1)).andExpect(jsonPath("$.inserted").value(0));
        var before = orderCheckpoint();
        orderHandler = exchange -> MockCrmServer.respond(exchange, 200, page("collision", false,
                ORDER_CHANGE.replace("O1", "O2"), ORDER_CHANGE.replace("O1", "CRM-EVT-101")));
        mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isConflict());
        assertThat(orderCheckpoint()).isEqualTo(before);
        assertThat(eventIds()).containsExactly("CRM-EVT-101", "CRM-EVT-102", "CRM-EVT-103", "O1");
    }

    private ConnectorCheckpoint orderCheckpoint() {
        return checkpoints.findCheckpoint(tenant, source, ORDERS).orElseThrow();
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
        UUID other = registerRest("other");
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

    @Nested
    class ReconciliationPreview {

        private static final String PREVIEW = URL + "/reconciliation/preview";

        @Autowired private HikariDataSource dataSource;

        @Test
        void detectsMissedChangeWithoutRepairingReceiptsCustomersOrCheckpoint() throws Exception {
            String first = """
                    {"changeId":"CRM-EVT-101","eventType":"customer.created","customerId":"CUS-101",
                     "name":"Alex Johnson","email":"alex@example.com","sourceVersion":1}
                    """;
            String second = """
                    {"changeId":"CRM-EVT-102","eventType":"customer.created","customerId":"CUS-102",
                     "name":"Sam","email":"sam@example.com","sourceVersion":1}
                    """;
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("cursor-002", true, first));
            sync().andExpect(status().isOk()).andExpect(jsonPath("$.inserted").value(1));
            worker.runOnce();
            var before = checkpoint();
            String receipt = storedEvent();
            String customer = storedCustomer();

            AtomicInteger requests = new AtomicInteger();
            handler = exchange -> {
                requests.incrementAndGet();
                if ("limit=3".equals(exchange.getRequestURI().getRawQuery())) {
                    MockCrmServer.respond(exchange, 200, page("cursor-002", true, first, second));
                } else {
                    MockCrmServer.respond(exchange, 400, "{}");
                }
            };
            for (int attempt = 1; attempt <= 2; attempt++) {
                preview().andExpect(status().isOk()).andExpect(content().json("""
                        {"streamName":"customer-changes","status":"COMPLETED","mode":"PREVIEW",
                         "checkpointRevision":1,"checked":2,"matched":1,"missing":1,"conflicts":0,
                         "discrepancies":[{"externalEventId":"CRM-EVT-102","type":"MISSING"}]}
                        """, JsonCompareMode.STRICT));
                assertThat(requests.get()).isEqualTo(attempt);
                assertThat(checkpoint()).isEqualTo(before);
                assertThat(storedEvent()).isEqualTo(receipt);
                assertThat(storedCustomer()).isEqualTo(customer);
            }
        }

        @ParameterizedTest
        @CsvSource({"normal,3", "empty,0"})
        void identicalHistoryHasNoDiscrepancies(String mode, int count) throws Exception {
            handler = exchange -> MockCrmServer.handle(exchange, mode);
            sync().andExpect(status().isOk());
            preview().andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("COMPLETED"))
                    .andExpect(jsonPath("$.checked").value(count))
                    .andExpect(jsonPath("$.matched").value(count))
                    .andExpect(jsonPath("$.missing").value(0))
                    .andExpect(jsonPath("$.conflicts").value(0))
                    .andExpect(jsonPath("$.discrepancies").isEmpty());
        }

        @ParameterizedTest
        @ValueSource(strings = {"payload", "eventType"})
        void classifiesContentDifferencesWithoutOverwritingTheOriginal(String difference) throws Exception {
            String original = change("E1", "C1", 1);
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false, original));
            sync().andExpect(status().isOk());
            String before = storedEvent();
            String altered = difference.equals("payload") ? original.replace("Alex", "Sam")
                    : original.replace("customer.created", "customer.updated");
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false, altered));
            preview().andExpect(status().isOk()).andExpect(content().json("""
                    {"streamName":"customer-changes","status":"COMPLETED","mode":"PREVIEW",
                     "checkpointRevision":1,"checked":1,"matched":0,"missing":0,"conflicts":1,
                     "discrepancies":[{"externalEventId":"E1","type":"CONFLICT"}]}
                    """, JsonCompareMode.STRICT));
            assertThat(storedEvent()).isEqualTo(before);
        }

        @Test
        void decimalReceiptAndIntegerChangeMatchInBothSyncAndPreview() throws Exception {
            mvc.perform(post(SOURCES + "/{source}/events", tenant, source).contentType("application/json")
                    .content("""
                            {"externalEventId":"E1","eventType":"customer.created","payload":{
                             "name":"Alex","sourceVersion":1.0,"customerId":"C1","email":"v1@example.com"}}
                            """)).andExpect(status().isCreated());
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false, change("E1", "C1", 1)));
            sync().andExpect(status().isOk()).andExpect(jsonPath("$.duplicates").value(1));
            preview().andExpect(status().isOk()).andExpect(jsonPath("$.matched").value(1))
                    .andExpect(jsonPath("$.discrepancies").isEmpty());
        }

        @Test
        void ignoresIdentitiesInAnotherTenantAndAnotherSourceOfThisTenant() throws Exception {
            UUID shop = registerShop();
            UUID other = registerRest("other");
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false));
            sync().andExpect(status().isOk());
            String second = change("E2", "C2", 1);
            String first = change("E1", "C1", 1);
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false, second));
            mvc.perform(post(URL, SHOP, shop)).andExpect(status().isOk());
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false, first));
            mvc.perform(post(URL, tenant, other)).andExpect(status().isOk());

            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", false, second, first));
            preview().andExpect(status().isOk()).andExpect(jsonPath("$.missing").value(2))
                    .andExpect(jsonPath("$.discrepancies[0].externalEventId").value("E2"))
                    .andExpect(jsonPath("$.discrepancies[1].externalEventId").value("E1"));
            assertThat(eventIds()).isEmpty();
        }

        @Test
        void rejectsMissingCheckpointWrongTenantAndUnsupportedStreamsBeforeSpendingQuota() throws Exception {
            AtomicInteger calls = new AtomicInteger();
            handler = orderHandler = exchange -> {
                calls.incrementAndGet();
                MockCrmServer.respond(exchange, 503, "{}");
            };
            preview().andExpect(status().isConflict());
            mvc.perform(post(PREVIEW, SHOP, source)).andExpect(status().isNotFound());
            for (String stream : List.of(ORDERS, "ticket-changes")) {
                mvc.perform(post(SYNC + stream + "/reconciliation/preview", tenant, source))
                        .andExpect(status().isBadRequest());
                assertThat(checkpoints.findCheckpoint(tenant, source, stream)).isEmpty();
            }
            assertThat(checkpoints.findCheckpoint(tenant, source, STREAM)).isEmpty();
            assertThat(jdbc.sql("SELECT count(*) FROM provider_rate_limits WHERE source_id = ?")
                    .param(source).query(Long.class).single()).isZero();
            assertThat(calls.get()).isZero();
        }

        @Test
        void differentOpaqueBoundarySuppressesAllClaims() throws Exception {
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("opaque +&/A", false));
            sync().andExpect(status().isOk());
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("opaque +&/a", false, change("E1", "C1", 1)));
            assertSkipped(preview(), "INCONCLUSIVE");
        }

        @Test
        void emptySyncDuringHistoricalFetchInvalidatesPreviewEvenWithSameCursor() throws Exception {
            sync().andExpect(status().isOk());
            var before = checkpoint();
            var fetching = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            handler = exchange -> {
                if ("limit=3".equals(exchange.getRequestURI().getRawQuery())) {
                    fetching.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        exchange.close();
                        return;
                    }
                }
                MockCrmServer.handle(exchange, "normal");
            };
            try (var pool = Executors.newSingleThreadExecutor()) {
                var pending = pool.submit(this::preview);
                try {
                    assertThat(fetching.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(dataSource.getHikariPoolMXBean().getActiveConnections()).isZero();
                    sync().andExpect(status().isOk()).andExpect(jsonPath("$.fetched").value(0));
                } finally {
                    release.countDown();
                }
                assertSkipped(pending.get(5, TimeUnit.SECONDS), "STALE_PREVIEW");
            }
            assertThat(checkpoint().cursorValue()).isEqualTo(before.cursorValue());
            assertThat(checkpoint().revision()).isEqualTo(2);
        }

        @Test
        void lastPermitSpentBySyncRejectsPreviewLocally() throws Exception {
            seedBucket(1);
            sync().andExpect(status().isOk());
            AtomicInteger calls = new AtomicInteger();
            handler = exchange -> {
                calls.incrementAndGet();
                MockCrmServer.respond(exchange, 503, "{}");
            };
            preview().andExpect(status().isTooManyRequests())
                    .andExpect(header().exists("Retry-After"))
                    .andExpect(jsonPath("$.errorCode").value("ACCOUNT_RATE_LIMITED"));
            assertThat(calls.get()).isZero();
        }

        @Test
        void providerThrottlingOfPreviewDefersNormalSync() throws Exception {
            sync().andExpect(status().isOk());
            var before = checkpoint();
            AtomicInteger calls = new AtomicInteger();
            handler = exchange -> {
                calls.incrementAndGet();
                exchange.getResponseHeaders().set("Retry-After", "120");
                MockCrmServer.respond(exchange, 429, "{}");
            };
            preview().andExpect(status().isTooManyRequests())
                    .andExpect(header().string("Retry-After", "120"))
                    .andExpect(jsonPath("$.retryAfterSeconds").value(120));
            sync().andExpect(status().isTooManyRequests());
            assertThat(calls.get()).isOne();
            assertThat(checkpoint()).isEqualTo(before);
        }

        @Test
        void rejectsMalformedInvalidAndDuplicateChangesEvenAtADifferentBoundary() throws Exception {
            sync().andExpect(status().isOk());
            var before = checkpoint();
            String valid = change("E1", "C1", 1);
            for (String invalid : List.of("{", page("other", false, valid, change("E2", "C2", 0)),
                    page("other", false, valid, valid), page(before.cursorValue(), false, valid, change("E1", "C2", 1)))) {
                handler = exchange -> MockCrmServer.respond(exchange, 200, invalid);
                preview().andExpect(status().isBadGateway()).andExpect(jsonPath("$.discrepancies").doesNotExist());
            }
            assertThat(checkpoint()).isEqualTo(before);
        }

        private void assertSkipped(ResultActions result, String expectedStatus) throws Exception {
            result.andExpect(status().isOk()).andExpect(content().json("""
                    {"streamName":"customer-changes","status":"%s","mode":"PREVIEW",
                     "checkpointRevision":1,"checked":0,"matched":0,"missing":0,"conflicts":0,
                     "discrepancies":[]}
                    """.formatted(expectedStatus), JsonCompareMode.STRICT));
        }

        private String storedCustomer() {
            return jdbc.sql("SELECT row_to_json(c)::text FROM customers c WHERE tenant_id = ?")
                    .param(tenant).query(String.class).single();
        }

        private ResultActions preview() throws Exception {
            return mvc.perform(post(PREVIEW, tenant, source));
        }
    }

    @Nested
    class Scheduling {

        private static final String SCHEDULE = URL + "/schedule";

        @Autowired private ConnectorSyncJobRepository jobs;
        @Autowired private ConnectorSyncJobRunner runner;
        @Autowired private ScheduledSyncPageWriter writer;
        @Autowired private ConnectorSyncService syncService;
        @Autowired private ApplicationContext application;
        @Autowired private TransactionTemplate transactions;

        @ParameterizedTest
        @ValueSource(strings = {"missing", "wrong-account", "forbidden", "revoked-grant"})
        void accessFailurePausesOnlyItsOwnJobAndKeepsThePreviousCursor(String failure) throws Exception {
            UUID shop = registerShop();
            schedule();
            runner.runOnce();
            var previous = checkpoint();
            var receipts = eventIds();
            makeDue();
            jobs.configure(SHOP, shop, STREAM, true, 30);
            switch (failure) {
                case "missing" -> retailToken = "";
                case "wrong-account" -> retailToken = TOKENS.get("shop-002");
                case "forbidden" -> handler = exchange -> MockCrmServer.respond(exchange, 403, "{}");
                case "revoked-grant" -> jdbc.sql("UPDATE source_connections SET credential_ref='stale' WHERE source_id=?")
                        .param(source).update();
            }
            runner.runOnce();
            var failed = job();
            assertThat(failed.enabled()).isFalse();
            assertThat(failed.lastErrorCode()).isEqualTo(switch (failure) {
                case "missing" -> "CREDENTIAL_UNAVAILABLE";
                case "revoked-grant" -> "ACCOUNT_NOT_AUTHORIZED";
                default -> "PROVIDER_AUTH_FAILED";
            });
            assertThat(failed.consecutiveFailures()).isOne();
            assertThat(checkpoint()).isEqualTo(previous);
            assertThat(eventIds()).isEqualTo(receipts);
            handler = exchange -> MockCrmServer.handle(exchange, "normal");
            runner.runOnce();
            assertThat(jobs.find(SHOP, shop, STREAM).orElseThrow().lastSuccessAt()).isNotNull();
        }

        @Test
        void schedulesStreamsIndependentlyThroughOrderFailureRetryAndDisable() throws Exception {
            String orderSchedule = ORDER_URL + "/schedule";
            String config = "{\"enabled\":true,\"intervalSeconds\":15}";
            mvc.perform(put(orderSchedule, tenant, source).contentType("application/json").content(config))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.streamName").value(ORDERS));
            mvc.perform(get(orderSchedule, tenant, source)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.intervalSeconds").value(15));
            runner.runOnce();
            var firstOrder = orderCheckpoint();
            assertThat(firstOrder.cursorValue()).isEqualTo("order-cursor-001");
            assertThat(checkpoints.findCheckpoint(tenant, source, STREAM)).isEmpty();

            orderHandler = exchange -> MockCrmServer.handle(exchange, "503");
            makeDue();
            putSchedule(tenant, source, "{\"enabled\":true,\"intervalSeconds\":30}").andExpect(status().isOk());
            runner.runOnce();
            var failed = jobs.find(tenant, source, ORDERS).orElseThrow();
            assertThat(failed.consecutiveFailures()).isOne();
            assertThat(failed.lastErrorCode()).isEqualTo("CRM_UNAVAILABLE");
            assertThat(orderCheckpoint()).isEqualTo(firstOrder);
            runner.runOnce();
            assertThat(checkpoint().cursorValue()).isEqualTo("cursor-003");
            assertThat(job().consecutiveFailures()).isZero();
            assertThat(job().intervalSeconds()).isEqualTo(30);
            assertThat(jobs.find(tenant, source, ORDERS)).contains(failed);

            orderHandler = exchange -> MockCrmServer.handle(exchange, "normal");
            jdbc.sql("UPDATE connector_sync_jobs SET next_run_at = now() WHERE source_id = ? AND stream_name = ?")
                    .param(source).param(ORDERS).update();
            runner.runOnce();
            assertThat(orderCheckpoint().cursorValue()).isEqualTo("order-cursor-002");
            assertThat(jobs.find(tenant, source, ORDERS).orElseThrow().consecutiveFailures()).isZero();
            mvc.perform(put(orderSchedule, tenant, source).contentType("application/json")
                    .content(config.replace("true", "false"))).andExpect(status().isOk())
                    .andExpect(jsonPath("$.enabled").value(false));
            assertThat(job().enabled()).isTrue();
            makeDue();
            runner.runOnce();
            assertThat(checkpoint().revision()).isEqualTo(2);
            assertThat(orderCheckpoint().revision()).isEqualTo(2);
            assertThat(jobs.claimNext()).isEmpty();
        }

        @Test
        void concurrentStreamLeasesAreDistinctAndOnlyTheMatchingOwnerCanComplete() {
            jobs.configure(tenant, source, "unregistered", true, 10);
            assertThat(jobs.claimNext()).isEmpty();
            schedule();
            jobs.configure(tenant, source, ORDERS, true, 15);
            makeDue();
            var customers = jobs.claimNext().orElseThrow();
            var orders = jobs.claimNext().orElseThrow();
            assertThat(customers.streamName()).isEqualTo(STREAM);
            assertThat(orders.streamName()).isEqualTo(ORDERS);
            assertThat(jobs.claimNext()).isEmpty();
            var orderPage = syncService.fetchPage(tenant, source, ORDERS);
            assertThatThrownBy(() -> writer.complete(customers, orderPage)).isInstanceOf(StaleSyncLeaseException.class);
            jdbc.sql("UPDATE connector_sync_jobs SET lease_until = now() - interval '1 second' WHERE source_id = ? AND stream_name = ?")
                    .param(source).param(ORDERS).update();
            var newOwner = jobs.claimNext().orElseThrow();
            assertThat(newOwner.streamName()).isEqualTo(ORDERS);
            assertThatThrownBy(() -> writer.complete(orders, orderPage)).isInstanceOf(StaleSyncLeaseException.class);
            writer.complete(customers, syncService.fetchPage(tenant, source, STREAM));
            syncService.synchronize(tenant, source, ORDERS);
            assertThatThrownBy(() -> writer.complete(newOwner, orderPage)).isInstanceOf(StaleCheckpointException.class);
            assertThat(checkpoint().revision()).isOne();
            assertThat(orderCheckpoint().revision()).isOne();
            assertThat(eventIds()).containsExactly("CRM-EVT-101", "CRM-EVT-102", "CRM-EVT-103", "ORDER-EVT-101");
        }

        @Test
        void managesOneScheduleWithoutExposingOrResettingItsLease() throws Exception {
            assertThat(application.getBeansOfType(ConnectorSyncScheduler.class)).isEmpty();
            mvc.perform(get(SCHEDULE, tenant, source)).andExpect(status().isNotFound());
            String config = "{\"enabled\":true,\"intervalSeconds\":30}";
            putSchedule(tenant, source, config).andExpect(status().isOk())
                    .andExpect(jsonPath("$.sourceId").value(source.toString()))
                    .andExpect(jsonPath("$.streamName").value(STREAM))
                    .andExpect(jsonPath("$.enabled").value(true))
                    .andExpect(jsonPath("$.intervalSeconds").value(30))
                    .andExpect(jsonPath("$.consecutiveFailures").value(0))
                    .andExpect(jsonPath("$.leaseToken").doesNotHaveJsonPath());
            var before = job();
            var claim = jobs.claimNext().orElseThrow();
            putSchedule(tenant, source, config).andExpect(status().isOk());
            assertThat(job()).isEqualTo(before);
            mvc.perform(get(SCHEDULE, tenant, source)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.tenantId").value(tenant))
                    .andExpect(jsonPath("$.leaseToken").doesNotHaveJsonPath())
                    .andExpect(jsonPath("$.nextRunAt").isString());
            putSchedule(tenant, source, "{\"enabled\":false,\"intervalSeconds\":3600}")
                    .andExpect(status().isOk()).andExpect(jsonPath("$.enabled").value(false));
            writer.complete(claim, syncService.fetchPage(tenant, source, STREAM));
            assertThat(job().enabled()).isFalse();
            assertThat(job().intervalSeconds()).isEqualTo(3600);
            assertThat(delaySeconds()).isEqualTo(3600);
            makeDue();
            assertThat(jobs.claimNext()).isEmpty();
            assertThat(jdbc.sql("SELECT count(*) FROM connector_sync_jobs WHERE tenant_id = ?")
                    .param(tenant).query(Long.class).single()).isOne();
        }

        @Test
        void enforcesOwnershipRestTypeAndIntegerInterval() throws Exception {
            String config = "{\"enabled\":true,\"intervalSeconds\":5}";
            UUID webhook = sources.register(tenant, new RegisterSourceRequest("Push", SourceType.WEBHOOK)).id();
            putSchedule(tenant, UUID.randomUUID(), config).andExpect(status().isNotFound());
            putSchedule("another", source, config).andExpect(status().isNotFound());
            putSchedule(tenant, webhook, config).andExpect(status().isBadRequest());
            mvc.perform(get(SCHEDULE, tenant, webhook)).andExpect(status().isBadRequest());
            for (String bad : List.of("4", "3601", "null", "5.5", "\"5\"", "4294967301")) {
                putSchedule(tenant, source, config.replace(":5", ":" + bad)).andExpect(status().isBadRequest());
            }
            putSchedule(tenant, source, "{}").andExpect(status().isBadRequest());
            putSchedule(tenant, source, config.replace("true", "\"true\"")).andExpect(status().isBadRequest());
            putSchedule(tenant, source, config).andExpect(status().isOk());
            mvc.perform(get(SCHEDULE, "another", source)).andExpect(status().isNotFound());
        }

        @Test
        void runsOnePagePerTickAndPreservesTheLinkedIdentityThroughAnEmptyPoll() {
            schedule();
            handler = exchange -> {
                String query = exchange.getRequestURI().getRawQuery();
                String response = switch (query) {
                    case "limit=3" -> page("a", true, change("E1", "C1", 1));
                    case "cursor=a&limit=3" -> page("b", false, change("E2", "C1", 2));
                    default -> page("b", false);
                };
                MockCrmServer.respond(exchange, 200, response);
            };
            runner.runOnce();
            assertThat(delaySeconds()).isOne();
            assertThat(eventIds()).containsExactly("E1");
            assertThat(checkpoint().cursorValue()).isEqualTo("a");
            worker.runOnce();
            UUID customer = jdbc.sql("SELECT id FROM customers WHERE tenant_id = ?")
                    .param(tenant).query(UUID.class).single();
            UUID canonical = identities.create(tenant, new CreateCanonicalCustomerRequest(customer, "AUTO"))
                    .customer().id();
            var original = context.getContext(tenant, canonical).identities().getFirst();

            makeDue();
            runner.runOnce();
            worker.runOnce();
            assertThat(checkpoint().cursorValue()).isEqualTo("b");
            assertThat(delaySeconds()).isEqualTo(30);
            var updated = context.getContext(tenant, canonical).identities().getFirst();
            assertThat(updated.sourceCustomerId()).isEqualTo(customer);
            assertThat(updated.linkedAt()).isEqualTo(original.linkedAt());
            assertThat(updated.sourceVersion()).isEqualTo(2);

            makeDue();
            runner.runOnce();
            runner.runOnce();
            assertThat(checkpoint().revision()).isEqualTo(3);
            assertThat(eventIds()).containsExactly("E1", "E2");
            assertThat(delaySeconds()).isEqualTo(30);
            assertThat(job().lastSuccessAt()).isNotNull();
        }

        @Test
        void persistsCappedBackoffAndResetsItAfterRecovery() {
            schedule();
            runner.runOnce();
            var before = checkpoint();
            var success = job().lastSuccessAt();
            handler = exchange -> MockCrmServer.handle(exchange, "503");
            int failures = 0;
            for (int delay : List.of(5, 10, 20, 40, 60, 60)) {
                makeDue();
                runner.runOnce();
                assertThat(delaySeconds()).isEqualTo(delay);
                assertThat(job().consecutiveFailures()).isEqualTo(++failures);
                assertThat(job().lastErrorCode()).isEqualTo("CRM_UNAVAILABLE");
                assertThat(job().lastSuccessAt()).isEqualTo(success);
                assertThat(checkpoint()).isEqualTo(before);
                var backoff = job();
                schedule();
                assertThat(job()).isEqualTo(backoff);
            }
            handler = exchange -> MockCrmServer.handle(exchange, "normal");
            makeDue();
            runner.runOnce();
            assertThat(job().consecutiveFailures()).isZero();
            assertThat(job().lastErrorCode()).isNull();
            assertThat(checkpoint().revision()).isEqualTo(before.revision() + 1);
        }

        @Test
        void manualOrderConsumesTheLastTokenAndScheduledCustomerDefersWithoutFailure() throws Exception {
            seedBucket(1);
            mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isOk());
            var receipts = eventIds();
            schedule();
            runner.runOnce();
            assertThat(job().lastErrorCode()).isEqualTo("ACCOUNT_RATE_LIMITED");
            assertThat(job().consecutiveFailures()).isZero();
            assertThat(delaySeconds()).isBetween(1, 1000);
            assertThat(checkpoint().revision()).isZero();
            assertThat(eventIds()).isEqualTo(receipts);
            assertThat(jobs.claimNext()).isEmpty();
            jdbc.sql("UPDATE provider_rate_limits SET last_refill_at = now() - interval '1 hour' WHERE source_id=?")
                    .param(source).update();
            makeDue();
            runner.runOnce();
            assertThat(checkpoint().revision()).isOne();
            assertThat(job().lastErrorCode()).isNull();
            mvc.perform(post(ORDER_URL, tenant, source)).andExpect(status().isTooManyRequests());
            assertThat(orderCheckpoint().revision()).isOne();
        }

        @Test
        void throttledAttemptCountsOnceAndLocalDeferralHonorsTheSameDeadline() {
            schedule();
            AtomicInteger calls = new AtomicInteger();
            handler = exchange -> {
                calls.incrementAndGet();
                exchange.getResponseHeaders().set("Retry-After", "120");
                MockCrmServer.respond(exchange, 429, "{}");
            };
            runner.runOnce();
            var first = job();
            assertThat(first.consecutiveFailures()).isOne();
            assertThat(first.lastErrorCode()).isEqualTo("CRM_RATE_LIMITED");
            makeDue();
            runner.runOnce();
            assertThat(job().lastErrorCode()).isEqualTo("ACCOUNT_RATE_LIMITED");
            assertThat(job().consecutiveFailures()).isOne();
            assertThat(job().nextRunAt()).isEqualTo(first.nextRunAt());
            assertThat(calls.get()).isOne();
            assertInitialCheckpoint();
        }

        @Test
        void honorsRateLimitAndTimeoutWithoutSavingAPage() {
            seedBucket(5);
            schedule();
            handler = exchange -> MockCrmServer.handle(exchange, "slow");
            runner.runOnce();
            assertThat(job().lastErrorCode()).isEqualTo("CRM_TIMEOUT");
            assertThat(delaySeconds()).isEqualTo(5);
            assertThat(tokens()).isEqualByComparingTo("4");
            for (String hint : List.of("missing", "bad", "123")) {
                jdbc.sql("UPDATE provider_rate_limits SET blocked_until=now() - interval '1 second' WHERE source_id=?")
                        .param(source).update();
                makeDue();
                handler = exchange -> {
                    if (!hint.equals("missing")) {
                        exchange.getResponseHeaders().add("Retry-After", hint);
                    }
                    MockCrmServer.handle(exchange, "429");
                };
                runner.runOnce();
                assertThat(job().lastErrorCode()).isEqualTo("CRM_RATE_LIMITED");
                assertThat(jdbc.sql("""
                        SELECT next_run_at = blocked_until FROM connector_sync_jobs
                        JOIN provider_rate_limits USING (tenant_id, source_id) WHERE source_id=?
                        """).param(source).query(Boolean.class).single()).isTrue();
                assertThat(delaySeconds()).isBetween(1, hint.equals("123") ? 123 : 60);
            }
            assertInitialCheckpoint();
        }

        @Test
        void conflictRollsBackReceiptsAndPausesOnlyTheAffectedSource() throws Exception {
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("a", true, change("E2", "C2", 1)));
            sync().andExpect(status().isOk());
            var before = checkpoint();
            schedule();
            handler = exchange -> MockCrmServer.respond(exchange, 200, page("b", false,
                    change("E1", "C1", 1), change("E2", "C2", 2)));
            runner.runOnce();
            assertThat(job().enabled()).isFalse();
            assertThat(job().lastErrorCode()).isEqualTo("EVENT_CONFLICT");
            assertThat(checkpoint()).isEqualTo(before);
            assertThat(eventIds()).containsExactly("E2");
            UUID other = registerRest("other");
            jobs.configure(tenant, other, STREAM, true, 60);
            runner.runOnce();
            assertThat(jobs.find(tenant, other, STREAM).orElseThrow().lastSuccessAt()).isNotNull();
        }

        @Test
        void concurrentClaimsProduceOneOwnerAndReclaimFencesLateSuccessAndFailure() throws Exception {
            schedule();
            var start = new CountDownLatch(1);
            try (var pool = Executors.newFixedThreadPool(2)) {
                Callable<Optional<ConnectorSyncClaim>> race = () -> {
                    start.await();
                    return jobs.claimNext();
                };
                var first = pool.submit(race);
                var second = pool.submit(race);
                start.countDown();
                var claims = Stream.of(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS))
                        .flatMap(Optional::stream).toList();
                assertThat(claims).hasSize(1);
                var old = claims.getFirst();
                var page = syncService.fetchPage(tenant, source, STREAM);
                jdbc.sql("UPDATE connector_sync_jobs SET lease_until = now() - interval '1 second' WHERE source_id = ?")
                        .param(source).update();
                assertThatThrownBy(() -> writer.complete(old, page)).isInstanceOf(StaleSyncLeaseException.class);
                var current = jobs.claimNext().orElseThrow();
                assertThat(current.leaseToken()).isNotEqualTo(old.leaseToken());
                assertThatThrownBy(() -> writer.complete(old, page)).isInstanceOf(StaleSyncLeaseException.class);
                assertThat(jobs.markFailed(old, new ConnectorRetryPolicy.Decision("TEST", 5, true, true))).isFalse();
                assertThat(jobs.defer(old, Instant.now().plusSeconds(600), false)).isFalse();
                assertInitialCheckpoint();
                writer.complete(current, page);
                assertThat(checkpoint().revision()).isOne();
                assertThat(job().enabled()).isTrue();
            }
        }

        @Test
        void skipsLockedJobAndClaimsAnotherDueSource() {
            schedule();
            UUID other = registerRest("other");
            jobs.configure(tenant, other, STREAM, true, 60);
            makeDue();
            try (var executor = Executors.newSingleThreadExecutor()) {
                transactions.executeWithoutResult(tx -> {
                    jdbc.sql("SELECT 1 FROM connector_sync_jobs WHERE source_id = ? FOR UPDATE")
                            .param(source).query(Integer.class).single();
                    try {
                        var next = executor.submit(jobs::claimNext).get(5, TimeUnit.SECONDS);
                        assertThat(next.orElseThrow().sourceId()).isEqualTo(other);
                    } catch (Exception failure) {
                        throw new AssertionError(failure);
                    }
                });
            }
            assertThat(jobs.claimNext().orElseThrow().sourceId()).isEqualTo(source);
        }

        @Test
        void expirationAfterCheckpointWriteRollsBackTheEntireCompletionTransaction() {
            schedule();
            var claim = jobs.claimNext().orElseThrow();
            var before = job();
            var pending = syncService.fetchPage(tenant, source, STREAM);
            // Simulate the clock crossing the lease deadline between the two writes.
            jdbc.sql("""
                    CREATE FUNCTION expire_sync_lease() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        UPDATE connector_sync_jobs SET lease_until = clock_timestamp() - INTERVAL '1 second'
                        WHERE tenant_id = NEW.tenant_id AND source_id = NEW.source_id
                          AND stream_name = NEW.stream_name AND lease_token IS NOT NULL;
                        RETURN NEW;
                    END $$
                    """).update();
            try {
                jdbc.sql("""
                        CREATE TRIGGER expire_sync_after_checkpoint AFTER UPDATE ON connector_checkpoints
                        FOR EACH ROW EXECUTE FUNCTION expire_sync_lease()
                        """).update();
                assertThatThrownBy(() -> writer.complete(claim, pending)).isInstanceOf(StaleSyncLeaseException.class);
                assertInitialCheckpoint();
                assertThat(job()).isEqualTo(before);
                assertThat(jdbc.sql("SELECT lease_token FROM connector_sync_jobs WHERE source_id = ?")
                        .param(source).query(UUID.class).single()).isEqualTo(claim.leaseToken());
            } finally {
                jdbc.sql("DROP TRIGGER IF EXISTS expire_sync_after_checkpoint ON connector_checkpoints").update();
                jdbc.sql("DROP FUNCTION expire_sync_lease()").update();
            }
        }

        @Test
        void manualSyncWinsDuringHttpAndScheduledWriterRetriesWithoutCountingAnOutage() throws Exception {
            schedule();
            CountDownLatch fetching = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger();
            handler = exchange -> {
                int call = calls.incrementAndGet();
                if (call == 1) {
                    fetching.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                    }
                }
                String id = call == 1 ? "automatic" : "manual";
                MockCrmServer.respond(exchange, 200, page(id, false, change(id, "C1", 1)));
            };
            try (var pool = Executors.newSingleThreadExecutor()) {
                var scheduled = pool.submit(runner::runOnce);
                try {
                    assertThat(fetching.await(5, TimeUnit.SECONDS)).isTrue();
                    // Another connection can lock the committed claim while the provider is waiting.
                    assertThat(jdbc.sql("""
                            SELECT lease_token FROM connector_sync_jobs WHERE source_id = ? FOR UPDATE NOWAIT
                            """).param(source).query(UUID.class).single()).isNotNull();
                    syncService.synchronize(tenant, source, STREAM);
                } finally {
                    release.countDown();
                }
                scheduled.get(5, TimeUnit.SECONDS);
            }
            assertThat(checkpoint().cursorValue()).isEqualTo("manual");
            assertThat(eventIds()).containsExactly("manual");
            assertThat(job().lastErrorCode()).isEqualTo("STALE_CHECKPOINT");
            assertThat(job().consecutiveFailures()).isZero();
            assertThat(delaySeconds()).isOne();
        }

        private ResultActions putSchedule(String tenantId, UUID id, String config) throws Exception {
            return mvc.perform(put(SCHEDULE, tenantId, id).contentType("application/json").content(config));
        }

        private void schedule() {
            jobs.configure(tenant, source, STREAM, true, 30);
        }

        private ConnectorSyncJob job() {
            return jobs.find(tenant, source, STREAM).orElseThrow();
        }

        private void makeDue() {
            jdbc.sql("UPDATE connector_sync_jobs SET next_run_at = now() - interval '1 day' WHERE source_id = ?")
                    .param(source).update();
        }

        private int delaySeconds() {
            return jdbc.sql("""
                    SELECT EXTRACT(EPOCH FROM (next_run_at - updated_at))::int FROM connector_sync_jobs
                    WHERE source_id = ? AND lease_token IS NULL AND lease_until IS NULL
                    """).param(source).query(Integer.class).single();
        }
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
