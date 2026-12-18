package com.contextfabric.connector.webhook;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.context.ContextQueryService;
import com.contextfabric.identity.CreateCanonicalCustomerRequest;
import com.contextfabric.identity.IdentityService;
import com.contextfabric.processing.EventWorker;
import com.contextfabric.source.RegisterSourceRequest;
import com.contextfabric.source.SourceService;
import com.contextfabric.source.SourceType;
import com.contextfabric.tenant.CreateTenantRequest;
import com.contextfabric.tenant.TenantService;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@AutoConfigureMockMvc
@Import({PostgresTestConfiguration.class, WebhookApiTests.FixedTime.class})
class WebhookApiTests {

    private static final long NOW = 1_800_000_000L;
    private static final String TIMESTAMP = "X-Webhook-Timestamp";
    private static final String SIGNATURE = "X-Webhook-Signature";
    private static final UUID SUPPORT = UUID.randomUUID();
    private static final UUID COMMERCE = UUID.randomUUID();
    private static final String SUPPORT_KEY = UUID.randomUUID().toString();
    private static final String COMMERCE_KEY = UUID.randomUUID().toString();
    private static final String TICKET = """
            {
              "eventId": "SUP-EVT-501",
              "type": "ticket.created",
              "data": {
                "ticketId": "SUP-501", "customerId": "CONTACT-902",
                "subject": "Product delivery delayed — पुणे", "priority": "HIGH",
                "status": "OPEN", "sourceVersion": 1
              }
            }
            """;

    @TestConfiguration(proxyBeanMethods = false)
    static class FixedTime {

        @Bean
        @Primary
        Clock fixedClock() {
            return Clock.fixed(Instant.ofEpochSecond(NOW), ZoneOffset.UTC);
        }
    }

    @DynamicPropertySource
    static void configureSecrets(DynamicPropertyRegistry properties) {
        properties.add("contextfabric.webhook.secrets." + SUPPORT, () -> SUPPORT_KEY);
        properties.add("contextfabric.webhook.secrets." + COMMERCE, () -> COMMERCE_KEY);
    }

    @Autowired private MockMvc mvc;
    @Autowired private JdbcClient jdbc;
    @Autowired private TenantService tenants;
    @Autowired private SourceService sources;
    @Autowired private EventWorker worker;
    @Autowired private IdentityService identities;
    @Autowired private ContextQueryService context;
    private String tenant;

    @BeforeEach
    void setUp() {
        tenant = tenants.create(new CreateTenantRequest("Webhook lab")).id();
        for (UUID source : List.of(SUPPORT, COMMERCE)) {
            jdbc.sql("INSERT INTO sources (id, tenant_id, name, type) VALUES (:id, :tenant, 'Test', 'WEBHOOK')")
                    .param("id", source).param("tenant", tenant).update();
        }
    }

    @AfterEach
    void cleanUp() {
        for (String table : List.of("customer_identity_mappings", "canonical_customers", "customers",
                "support_tickets", "orders", "raw_events", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id = :tenant").param("tenant", tenant).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id = :tenant").param("tenant", tenant).update();
    }

    @Test
    void acceptsAnEventThenDeduplicatesAResignedRetryAndRejectsAConflict() throws Exception {
        var result = mvc.perform(signed(TICKET, NOW - 300))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.externalEventId").value("SUP-EVT-501"))
                .andExpect(jsonPath("$.eventType").value("ticket.created"))
                .andExpect(jsonPath("$.status").value("RECEIVED")).andReturn().getResponse();
        String receiptId = JsonPath.read(result.getContentAsString(), "$.id");
        String receiptPath = "/api/v1/tenants/" + tenant + "/sources/" + SUPPORT + "/events/" + receiptId;
        assertThat(result.getHeader(HttpHeaders.LOCATION)).isEqualTo("http://localhost" + receiptPath);
        mvc.perform(get(receiptPath)).andExpect(status().isOk()).andExpect(content().json(result.getContentAsString()));
        assertThat(jdbc.sql("SELECT count(*) FROM support_tickets WHERE tenant_id = :tenant")
                .param("tenant", tenant).query(Long.class).single()).isZero();

        worker.runOnce();
        mvc.perform(signed(TICKET.strip(), NOW + 300))
                .andExpect(status().isOk()).andExpect(jsonPath("$.id").value(receiptId))
                .andExpect(jsonPath("$.status").value("COMPLETED")).andExpect(header().doesNotExist(HttpHeaders.LOCATION));
        mvc.perform(signed(TICKET.replace("HIGH", "LOW"), NOW))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
        assertThat(receipts()).isOne();
        assertThat(jdbc.sql("SELECT priority FROM support_tickets WHERE last_event_id = :id")
                .param("id", UUID.fromString(receiptId)).query(String.class).single()).isEqualTo("HIGH");
    }

    @Test
    void signedCustomerAndTicketUpdateReachTheLinkedContextViaTheExistingWorker() throws Exception {
        String customer = """
                {"eventId":"SUP-C1","type":"customer.created","data":{"customerId":"CONTACT-902",
                 "name":"Alex","email":"alex@example.com","sourceVersion":1}}
                """;
        mvc.perform(signed(customer, NOW)).andExpect(status().isCreated());
        worker.runOnce();
        UUID customerId = jdbc.sql("SELECT id FROM customers WHERE tenant_id = :tenant AND source_id = :source")
                .param("tenant", tenant).param("source", SUPPORT).query(UUID.class).single();
        UUID canonicalId = identities.create(tenant, new CreateCanonicalCustomerRequest(customerId, "WEBHOOK-LAB"))
                .customer().id();
        mvc.perform(signed(TICKET, NOW)).andExpect(status().isCreated());
        worker.runOnce();
        var first = context.getContext(tenant, canonicalId).tickets().getFirst();
        String update = TICKET.replace("SUP-EVT-501", "SUP-EVT-502").replace("ticket.created", "ticket.updated")
                .replace("OPEN", "RESOLVED").replace("\"sourceVersion\": 1", "\"sourceVersion\": 2");
        mvc.perform(signed(update, NOW)).andExpect(status().isCreated());
        worker.runOnce();
        var updated = context.getContext(tenant, canonicalId).tickets().getFirst();
        assertThat(updated.id()).isEqualTo(first.id());
        assertThat(updated.status().name()).isEqualTo("RESOLVED");
        assertThat(updated.sourceVersion()).isEqualTo(2);
        assertThat(updated.lastEventId()).isNotEqualTo(first.lastEventId());
    }

    @Test
    void rejectsTamperedBytesAndAuthenticatesBeforeParsing() throws Exception {
        mvc.perform(signed(TICKET, NOW).content(TICKET.strip())).andExpect(status().isUnauthorized());
        mvc.perform(signed(TICKET, NOW).content("{")).andExpect(status().isUnauthorized());
        mvc.perform(signed(TICKET, NOW).content(TICKET.replace("HIGH", "LOW"))).andExpect(status().isUnauthorized());
        mvc.perform(delivery(tenant, SUPPORT, TICKET).header(TIMESTAMP, NOW + 1)
                        .header(SIGNATURE, sign(TICKET, NOW))).andExpect(status().isUnauthorized());
        assertThat(receipts()).isZero();
    }

    @Test
    void rejectsMissingAndRepeatedAuthenticationHeaders() throws Exception {
        String signature = sign(TICKET, NOW);
        mvc.perform(delivery(tenant, SUPPORT, TICKET).header(TIMESTAMP, NOW)).andExpect(status().isUnauthorized());
        mvc.perform(delivery(tenant, SUPPORT, TICKET).header(SIGNATURE, signature)).andExpect(status().isUnauthorized());
        mvc.perform(signed(TICKET, NOW).header(TIMESTAMP, NOW)).andExpect(status().isUnauthorized());
        mvc.perform(signed(TICKET, NOW).header(SIGNATURE, signature)).andExpect(status().isUnauthorized());
        assertThat(receipts()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "abc", "-1", "1800000000.0", "+1800000000", "9999999999999999999",
            "1799999699", "1800000301", "1800000000000"})
    void rejectsMalformedExpiredAndFutureTimestampsEvenWhenSigned(String timestamp) throws Exception {
        mvc.perform(delivery(tenant, SUPPORT, TICKET).header(TIMESTAMP, timestamp)
                        .header(SIGNATURE, MockWebhookSender.sign(SUPPORT_KEY, timestamp, TICKET.getBytes(StandardCharsets.UTF_8))))
                .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.detail").value("Webhook authentication failed"));
        assertThat(receipts()).isZero();
    }

    @Test
    void rejectsInvalidHexLengthsAndAlgorithms() throws Exception {
        String signature = sign(TICKET, NOW);
        for (String invalid : List.of("", "sha256=", signature.substring(1), signature + "0",
                signature.replace("sha256=", "sha512="), "sha256=" + "z".repeat(64))) {
            mvc.perform(delivery(tenant, SUPPORT, TICKET).header(TIMESTAMP, NOW).header(SIGNATURE, invalid))
                    .andExpect(status().isUnauthorized());
        }
        assertThat(receipts()).isZero();
    }

    @Test
    void validatesTheMappedEnvelopeAndRequiresOneJsonObject() throws Exception {
        for (String invalid : List.of("", "{", "null", "[]", "{}", TICKET + "{}",
                TICKET.replace("\"SUP-EVT-501\"", "7"), TICKET.replace("\"ticket.created\"", "false"),
                TICKET.replace("SUP-EVT-501", " "), TICKET.replace("SUP-EVT-501", "x".repeat(201)),
                TICKET.replace("ticket.created", "x".repeat(101)), TICKET.replace("ticket.created", " "),
                TICKET.replace("\"eventId\":", "\"eventId\":\"a\", \"eventId\":"),
                "{\"eventId\":\"E\",\"type\":\"customer.created\",\"data\":[]}",
                TICKET.replace("SUP-EVT-501", "\\u0000"))) {
            mvc.perform(signed(invalid, NOW)).andExpect(status().isBadRequest());
        }
        assertThat(receipts()).isZero();
    }

    @Test
    void requiresTheCorrectTenantSourceTypeAndSourceSpecificSecret() throws Exception {
        UUID rest = sources.register(tenant, new RegisterSourceRequest("CRM", SourceType.REST)).id();
        UUID unconfigured = sources.register(tenant, new RegisterSourceRequest("No key", SourceType.WEBHOOK)).id();
        String signature = sign(TICKET, NOW);
        mvc.perform(delivery("another-tenant", SUPPORT, TICKET).header(TIMESTAMP, NOW).header(SIGNATURE, signature))
                .andExpect(status().isNotFound());
        mvc.perform(delivery(tenant, UUID.randomUUID(), TICKET)).andExpect(status().isNotFound());
        mvc.perform(delivery(tenant, rest, TICKET)).andExpect(status().isBadRequest());
        for (UUID other : List.of(unconfigured, COMMERCE)) {
            mvc.perform(delivery(tenant, other, TICKET).header(TIMESTAMP, NOW).header(SIGNATURE, signature))
                    .andExpect(status().isUnauthorized());
        }
        assertThat(receipts()).isZero();
        assertThatThrownBy(() -> new WebhookSecretProvider(Map.of(SUPPORT, SUPPORT_KEY, COMMERCE, SUPPORT_KEY)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void enforcesTheByteLimitAndRequiresJsonContentType() throws Exception {
        String atLimit = TICKET + " ".repeat(256 * 1024 - TICKET.getBytes(StandardCharsets.UTF_8).length);
        mvc.perform(delivery(tenant, SUPPORT, atLimit + " ")).andExpect(status().is(413));
        mvc.perform(signed(TICKET, NOW).contentType(MediaType.TEXT_PLAIN)).andExpect(status().isUnsupportedMediaType());
        assertThat(receipts()).isZero();
        mvc.perform(signed(atLimit, NOW)).andExpect(status().isCreated());
    }

    @Test
    void concurrentIdenticalDeliveriesInsertOneReceipt() throws Exception {
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> mvc.perform(signed(TICKET, NOW)).andReturn().getResponse());
            var second = executor.submit(() -> mvc.perform(signed(TICKET, NOW + 1)).andReturn().getResponse());
            var a = first.get(10, TimeUnit.SECONDS);
            var b = second.get(10, TimeUnit.SECONDS);
            assertThat(List.of(a.getStatus(), b.getStatus())).containsExactlyInAnyOrder(201, 200);
            assertThat(a.getContentAsString()).isEqualTo(b.getContentAsString());
        }
        assertThat(receipts()).isOne();
    }

    private MockHttpServletRequestBuilder signed(String body, long timestamp) throws Exception {
        return delivery(tenant, SUPPORT, body).header(TIMESTAMP, timestamp).header(SIGNATURE, sign(body, timestamp));
    }

    private static String sign(String body, long timestamp) throws Exception {
        return MockWebhookSender.sign(SUPPORT_KEY, Long.toString(timestamp), body.getBytes(StandardCharsets.UTF_8));
    }

    private static MockHttpServletRequestBuilder delivery(String tenant, UUID source, String body) {
        return post("/api/v1/tenants/{tenant}/sources/{source}/webhooks", tenant, source)
                .contentType(MediaType.APPLICATION_JSON).content(body.getBytes(StandardCharsets.UTF_8));
    }

    private long receipts() {
        return jdbc.sql("SELECT count(*) FROM raw_events WHERE tenant_id = :tenant")
                .param("tenant", tenant).query(Long.class).single();
    }
}
