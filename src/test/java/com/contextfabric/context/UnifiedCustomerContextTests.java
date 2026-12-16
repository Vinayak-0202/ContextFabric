package com.contextfabric.context;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.identity.CreateCanonicalCustomerRequest;
import com.contextfabric.identity.IdentityRepository;
import com.contextfabric.identity.IdentityService;
import com.contextfabric.identity.LinkIdentityRequest;
import com.contextfabric.processing.EventWorkRepository;
import com.contextfabric.processing.EventWorker;
import com.contextfabric.processing.StaleClaimException;
import com.contextfabric.processing.TransactionalEventProcessingService;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@AutoConfigureMockMvc
@Import(PostgresTestConfiguration.class)
class UnifiedCustomerContextTests {

    private static final String ORDER = """
            {"orderId":"ORD-501","customerId":"BUY-501","amountMinor":450000,
             "currency":"INR","status":"CREATED","sourceVersion":1}
            """;
    private static final String TICKET = """
            {"ticketId":"SUP-201","customerId":"CONTACT-902","subject":"Order not delivered",
             "priority":"HIGH","status":"OPEN","sourceVersion":1}
            """;

    @Autowired private MockMvc mvc;
    @Autowired private JdbcClient jdbc;
    @Autowired private EventWorker worker;
    @Autowired private EventWorkRepository work;
    @Autowired private TransactionalEventProcessingService processor;
    @Autowired private IdentityService identityService;
    @Autowired private ContextQueryService context;
    @MockitoSpyBean private IdentityRepository identities;

    private final String tenant = UUID.randomUUID().toString();
    private final String otherTenant = UUID.randomUUID().toString();
    private final UUID commerce = UUID.randomUUID();
    private final UUID support = UUID.randomUUID();
    private final UUID otherCommerce = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        for (String tenantId : List.of(tenant, otherTenant)) {
            jdbc.sql("INSERT INTO tenants (id, name) VALUES (:id, 'RetailCo')").param("id", tenantId).update();
        }
        addSource(tenant, commerce, "Commerce");
        addSource(tenant, support, "Support");
        addSource(otherTenant, otherCommerce, "Commerce");
    }

    @AfterEach
    void cleanUp() {
        for (String table : List.of("customer_identity_mappings", "canonical_customers", "orders",
                "support_tickets", "customers", "raw_events", "sources")) {
            jdbc.sql("DELETE FROM " + table + " WHERE tenant_id IN (:tenants)")
                    .param("tenants", List.of(tenant, otherTenant)).update();
        }
        jdbc.sql("DELETE FROM tenants WHERE id IN (:tenants)").param("tenants", List.of(tenant, otherTenant)).update();
    }

    @Test
    void resolvesActivityAfterProjectionAndLinkWithTenantAndSourceScoping() throws Exception {
        UUID orderEvent = submit(tenant, commerce, "ORD-EVT-001", "order.created", ORDER);
        UUID ticketEvent = submit(tenant, support, "SUP-EVT-001", "ticket.created", TICKET);
        runAndExpect(orderEvent, "COMPLETED");
        runAndExpect(ticketEvent, "COMPLETED");
        runAndExpect(submit(otherTenant, otherCommerce, "ORD-EVT-001", "order.created", ORDER), "COMPLETED");
        project(support, "order.created", ORDER);

        UUID canonical = group(customer(commerce, "BUY-501", 1));
        assertThat(context.getContext(tenant, canonical).tickets()).isEmpty();
        UUID supportCustomer = customer(support, "CONTACT-902", 1);
        assertThat(context.getContext(tenant, canonical).tickets()).isEmpty();
        link(canonical, supportCustomer);

        project(commerce, "order.created", ORDER.replace("ORD-501", "ORD-502"));
        project(support, "ticket.created", TICKET.replace("SUP-201", "SUP-202"));
        project(support, "ticket.created", TICKET.replace("SUP-201", "SUP-203"));
        mvc.perform(get(path(tenant, canonical)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.canonicalCustomerId").value(canonical.toString()))
                .andExpect(jsonPath("$.identities.length()").value(2))
                .andExpect(jsonPath("$.orders.length()").value(2))
                .andExpect(jsonPath("$.orders[1].lastEventId").value(orderEvent.toString()))
                .andExpect(jsonPath("$.orders[1].amountMinor").value(450000))
                .andExpect(jsonPath("$.ordersHasMore").value(false))
                .andExpect(jsonPath("$.tickets.length()").value(3))
                .andExpect(jsonPath("$.tickets[2].lastEventId").value(ticketEvent.toString()))
                .andExpect(jsonPath("$.tickets[2].priority").value("HIGH"))
                .andExpect(jsonPath("$.ticketsHasMore").value(false));
        mvc.perform(get(path(otherTenant, canonical))).andExpect(status().isNotFound());
    }

    @Test
    void newerVersionsRetainUuidAndNoOpsRetainProvenance() throws Exception {
        UUID canonical = group(customer(commerce, "BUY-501", 1));
        link(canonical, customer(support, "CONTACT-902", 1));
        project(commerce, "order.created", ORDER);
        project(support, "ticket.created", TICKET);
        var original = context.getContext(tenant, canonical);

        String currentOrder = ORDER.replace("450000", "0").replace("INR", "USD")
                .replace("CREATED", "PAID").replace("Version\":1", "Version\":3");
        String currentTicket = TICKET.replace("Order not delivered", "Order delivered").replace("HIGH", "LOW")
                .replace("OPEN", "RESOLVED").replace("Version\":1", "Version\":3");
        UUID orderUpdate = project(commerce, "order.updated", currentOrder);
        UUID ticketUpdate = project(support, "ticket.updated", currentTicket);
        var updated = context.getContext(tenant, canonical);
        assertThat(updated.orders().getFirst()).satisfies(row -> {
            assertThat(row.id()).isEqualTo(original.orders().getFirst().id());
            assertThat(row.amountMinor()).isZero();
            assertThat(row.currency()).isEqualTo("USD");
            assertThat(row.status().name()).isEqualTo("PAID");
            assertThat(row.sourceVersion()).isEqualTo(3);
            assertThat(row.lastEventId()).isEqualTo(orderUpdate);
        });
        assertThat(updated.tickets().getFirst()).satisfies(row -> {
            assertThat(row.id()).isEqualTo(original.tickets().getFirst().id());
            assertThat(row.subject()).isEqualTo("Order delivered");
            assertThat(row.status().name()).isEqualTo("RESOLVED");
            assertThat(row.sourceVersion()).isEqualTo(3);
            assertThat(row.lastEventId()).isEqualTo(ticketUpdate);
        });

        project(commerce, "order.updated", ORDER);
        project(support, "ticket.updated", TICKET);
        project(commerce, "order.updated", currentOrder);
        project(support, "ticket.updated", currentTicket);
        fail(commerce, "order.updated", currentOrder.replace("BUY-501", "OTHER"));
        fail(support, "ticket.updated", currentTicket.replace("LOW", "MEDIUM"));
        assertThat(context.getContext(tenant, canonical)).isEqualTo(updated);
    }

    @ParameterizedTest
    @CsvSource({
            "order.updated,450000,-1", "order.updated,450000,2.5", "order.updated,450000,2.0",
            "order.updated,450000,2e0", "order.updated,450000,0e999", "order.updated,450000,9223372036854775808",
            "order.updated,INR,EUR", "order.updated,CREATED,UNKNOWN",
            "ticket.updated,Version\":1,Version\":0", "ticket.updated,Version\":1,Version\":2.0",
            "ticket.updated,Version\":1,Version\":2e2",
            "ticket.updated,Version\":1,'Version\":\"1\"'", "ticket.updated,HIGH,URGENT", "ticket.updated,OPEN,CREATED"
    })
    void invalidSnapshotsUseTheWorkerFailurePath(String type, String valid, String invalid) throws Exception {
        if (type.startsWith("order.")) {
            fail(commerce, type, ORDER.replace(valid, invalid));
        } else {
            fail(support, type, TICKET.replace(valid, invalid));
        }
    }

    @Test
    void rejectsMissingFieldsAndUnknownEventTypes() throws Exception {
        fail(support, "ticket.updated", TICKET.replace("\"subject\":\"Order not delivered\",", ""));
        fail(support, "invoice.created", "{}");
    }

    @Test
    void staleClaimsRollBackBothTypesOfWrites() throws Exception {
        submit(commerce, "order.created", ORDER);
        submit(support, "ticket.created", TICKET);
        for (int i = 0; i < 2; i++) {
            var claim = work.claimNext().orElseThrow();
            jdbc.sql("UPDATE raw_events SET lease_until = clock_timestamp() - INTERVAL '1 second' WHERE id = :id")
                    .param("id", claim.id()).update();
            assertThatThrownBy(() -> processor.processAndComplete(claim)).isInstanceOf(StaleClaimException.class);
        }
        for (String table : List.of("orders", "support_tickets")) {
            assertThat(jdbc.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = :tenant")
                    .param("tenant", tenant).query(Long.class).single()).isZero();
        }
    }

    @Test
    void boundsPreviewsAndDistinguishesEmptyGroupsFromUnknownGroups() throws Exception {
        UUID empty = identities.createCanonicalCustomer(tenant, UUID.randomUUID()).id();
        mvc.perform(get(path(tenant, empty))).andExpect(status().isOk())
                .andExpect(jsonPath("$.identities").isEmpty()).andExpect(jsonPath("$.orders").isEmpty())
                .andExpect(jsonPath("$.tickets").isEmpty());
        mvc.perform(get(path(tenant, UUID.randomUUID()))).andExpect(status().isNotFound());

        UUID canonical = group(customer(commerce, "BUY-501", 1));
        for (int i = 0; i < 21; i++) {
            project(commerce, "order.created", ORDER.replace("ORD-501", "ORD-" + i));
        }
        jdbc.sql("UPDATE orders SET updated_at = TIMESTAMPTZ '2026-12-15 00:00:00Z' WHERE tenant_id = :tenant")
                .param("tenant", tenant).update();
        var response = context.getContext(tenant, canonical);
        assertThat(response.orders()).hasSize(20).isSortedAccordingTo((left, right) ->
                right.id().toString().compareTo(left.id().toString()));
        assertThat(response.ordersHasMore()).isTrue();
        assertThat(response.ticketsHasMore()).isFalse();
    }

    @Test
    void readsOneSnapshotWhenEventsCommitBetweenQueries() throws Exception {
        UUID canonical = group(customer(commerce, "BUY-501", 1));
        try (var executor = Executors.newSingleThreadExecutor()) {
            doAnswer(invocation -> {
                Object result = invocation.callRealMethod();
                executor.submit(() -> {
                    customer(commerce, "BUY-501", 2);
                    project(commerce, "order.created", ORDER);
                    return null;
                }).get(10, TimeUnit.SECONDS);
                return result;
            }).doCallRealMethod().when(identities).findContext(tenant, canonical);

            var first = context.getContext(tenant, canonical);
            assertThat(first.identities().getFirst().sourceVersion()).isEqualTo(1);
            assertThat(first.orders()).isEmpty();
            var second = context.getContext(tenant, canonical);
            assertThat(second.identities().getFirst().sourceVersion()).isEqualTo(2);
            assertThat(second.orders()).hasSize(1);
        }
    }

    private void addSource(String tenantId, UUID id, String name) {
        jdbc.sql("INSERT INTO sources (id, tenant_id, name, type) VALUES (:id, :tenant, :name, 'WEBHOOK')")
                .param("id", id).param("tenant", tenantId).param("name", name).update();
    }

    private UUID customer(UUID sourceId, String externalId, long version) throws Exception {
        project(sourceId, "customer.updated", """
                {"customerId":"%s","name":"Alex","email":"alex@example.com","sourceVersion":%d}
                """.formatted(externalId, version));
        return jdbc.sql("""
                SELECT id FROM customers WHERE tenant_id = :tenant AND source_id = :source AND external_customer_id = :id
                """).param("tenant", tenant).param("source", sourceId).param("id", externalId).query(UUID.class).single();
    }

    private UUID group(UUID customerId) {
        return identityService.create(tenant, new CreateCanonicalCustomerRequest(customerId, "RETAILCO-CASE-001"))
                .customer().id();
    }

    private void link(UUID canonical, UUID customerId) {
        identityService.link(tenant, canonical, customerId, new LinkIdentityRequest("RETAILCO-CASE-001"));
    }

    private UUID project(UUID sourceId, String type, String payload) throws Exception {
        UUID eventId = submit(sourceId, type, payload);
        runAndExpect(eventId, "COMPLETED");
        return eventId;
    }

    private void fail(UUID sourceId, String type, String payload) throws Exception {
        UUID eventId = submit(sourceId, type, payload);
        runAndExpect(eventId, "RETRY_WAIT");
        jdbc.sql("UPDATE raw_events SET available_at = clock_timestamp() + INTERVAL '1 hour' WHERE id = :id")
                .param("id", eventId).update();
    }

    private UUID submit(UUID sourceId, String type, String payload) throws Exception {
        return submit(tenant, sourceId, UUID.randomUUID().toString(), type, payload);
    }

    private UUID submit(String tenantId, UUID sourceId, String externalId, String type, String payload) throws Exception {
        var response = mvc.perform(post("/api/v1/tenants/{tenant}/sources/{source}/events", tenantId, sourceId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"externalEventId":"%s","eventType":"%s","payload":%s}
                                """.formatted(externalId, type, payload)))
                .andExpect(status().isCreated()).andReturn().getResponse();
        return UUID.fromString(JsonPath.read(response.getContentAsString(), "$.id"));
    }

    private void runAndExpect(UUID eventId, String status) {
        worker.runOnce();
        assertThat(jdbc.sql("SELECT status FROM raw_events WHERE id = :id").param("id", eventId)
                .query(String.class).single()).isEqualTo(status);
    }

    private static String path(String tenantId, UUID canonical) {
        return "/api/v1/tenants/" + tenantId + "/canonical-customers/" + canonical + "/context";
    }
}
