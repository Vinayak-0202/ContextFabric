package com.contextfabric.ingestion;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.processing.ClaimedEvent;
import com.contextfabric.processing.EventWorkRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.ResultMatcher;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@Import(PostgresTestConfiguration.class)
@AutoConfigureMockMvc
class IngestionApiTests {

    private static final String EVENT = """
            {
              "externalEventId": "EVT-001",
              "eventType": "customer.created",
              "payload": {"name": "Alex", "items": [1, {"price": 0.123456789012345678901}]}
            }
            """;
    private static final String EQUIVALENT_EVENT = """
            {
              "payload": {"items": [1.0, {"price": 0.1234567890123456789010}], "name": "Alex"},
              "eventType": "customer.created",
              "externalEventId": "EVT-001"
            }
            """;

    @Autowired
    private MockMvc mvc;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private JsonMapper jsonMapper;

    @Autowired
    private EventWorkRepository eventWorkRepository;

    private final List<String> tenants = new ArrayList<>();

    @AfterEach
    void deleteFixtures() {
        for (String tenantId : tenants) {
            jdbcClient.sql("DELETE FROM raw_events WHERE tenant_id = :tenantId")
                    .param("tenantId", tenantId).update();
            jdbcClient.sql("DELETE FROM sources WHERE tenant_id = :tenantId")
                    .param("tenantId", tenantId).update();
            jdbcClient.sql("DELETE FROM tenants WHERE id = :tenantId")
                    .param("tenantId", tenantId).update();
        }
    }

    @Test
    void createsReceiptAndReturnsItOnGetAndEquivalentRetry() throws Exception {
        String path = seedEventsPath(seedTenant());
        MvcResult creation = submit(path, EVENT)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.externalEventId").value("EVT-001"))
                .andExpect(jsonPath("$.eventType").value("customer.created"))
                .andExpect(jsonPath("$.status").value("RECEIVED"))
                .andExpect(jsonPath("$.payload").doesNotHaveJsonPath())
                .andReturn();
        EventReceipt receipt = readReceipt(creation);
        UUID id = receipt.id();
        assertThat(receipt.receivedAt()).isBeforeOrEqualTo(Instant.now());
        assertThat(creation.getResponse().getHeader(HttpHeaders.LOCATION))
                .isEqualTo("http://localhost" + path + "/" + id);

        mvc.perform(get(path + "/" + id))
                .andExpect(status().isOk())
                .andExpect(matchesReceipt(receipt, EventStatus.RECEIVED));
        submit(path, EQUIVALENT_EVENT)
                .andExpect(status().isOk())
                .andExpect(header().doesNotExist(HttpHeaders.LOCATION))
                .andExpect(matchesReceipt(receipt, EventStatus.RECEIVED));
    }

    @Test
    void retriesAndLookupReturnCurrentStatusForTheSameEvent() throws Exception {
        String path = seedEventsPath(seedTenant());
        EventReceipt original = readReceipt(submit(path, EVENT).andExpect(status().isCreated()).andReturn());
        assertThat(original.status()).isEqualTo(EventStatus.RECEIVED);

        ClaimedEvent claim = eventWorkRepository.claimNext().orElseThrow();
        assertThat(claim.id()).isEqualTo(original.id());
        submit(path, EQUIVALENT_EVENT)
                .andExpect(status().isOk())
                .andExpect(matchesReceipt(original, EventStatus.PROCESSING));

        assertThat(eventWorkRepository.markCompleted(claim.id(), claim.attemptNumber())).isTrue();
        mvc.perform(get(path + "/" + original.id()))
                .andExpect(status().isOk())
                .andExpect(matchesReceipt(original, EventStatus.COMPLETED));
        submit(path, EQUIVALENT_EVENT)
                .andExpect(status().isOk())
                .andExpect(matchesReceipt(original, EventStatus.COMPLETED));
    }

    @Test
    void receiptLocationPreservesEncodedTenantId() throws Exception {
        String tenantId = seedTenant("Legacy Tenant " + UUID.randomUUID());
        String encodedTenantId = tenantId.replace(" ", "%20");
        String url = "http://localhost" + eventsPath(encodedTenantId, seedSource(tenantId));
        String location = mvc.perform(post(URI.create(url))
                        .contentType(MediaType.APPLICATION_JSON).content(EVENT))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getHeader(HttpHeaders.LOCATION);

        assertThat(location).startsWith(url + "/");
        mvc.perform(get(URI.create(location))).andExpect(status().isOk());
    }

    @Test
    void rejectsChangedContentAndKeepsOriginalReceipt() throws Exception {
        String path = seedEventsPath(seedTenant());
        EventReceipt original = readReceipt(submit(path, EVENT).andExpect(status().isCreated()).andReturn());

        List<String> conflicts = List.of(
                EVENT.replace("customer.created", "customer.updated"),
                EVENT.replace("0.123456789012345678901", "0.123456789012345678902"),
                EVENT.replace("[1, {\"price\": 0.123456789012345678901}]", "[{\"price\": 0.123456789012345678901}, 1]")
        );
        for (String conflict : conflicts) {
            submit(path, conflict)
                    .andExpect(status().isConflict())
                    .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
        }
        submit(path, EVENT).andExpect(status().isOk()).andExpect(matchesReceipt(original, EventStatus.RECEIVED));
    }

    @Test
    void scopesEventIdentityAndReceiptLookupToTenantAndSource() throws Exception {
        String tenant = seedTenant();
        UUID source = seedSource(tenant);
        String otherTenant = seedTenant();
        String path = eventsPath(tenant, source);
        String siblingPath = seedEventsPath(tenant);
        String anotherTenantPath = seedEventsPath(otherTenant);
        String mismatchedPath = eventsPath(otherTenant, source);

        UUID id = readReceipt(submit(path, EVENT).andExpect(status().isCreated()).andReturn()).id();
        submit(siblingPath, EVENT).andExpect(status().isCreated());
        submit(anotherTenantPath, EVENT).andExpect(status().isCreated());
        submit(mismatchedPath, EVENT).andExpect(status().isNotFound());
        mvc.perform(get(mismatchedPath + "/" + id)).andExpect(status().isNotFound());
        mvc.perform(get(siblingPath + "/" + id)).andExpect(status().isNotFound());
        mvc.perform(get(anotherTenantPath + "/" + id)).andExpect(status().isNotFound());
        mvc.perform(get(path + "/" + UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"externalEventId\":\"EVT-001\",\"eventType\":\"customer.created\"}",
            "{\"externalEventId\":\"EVT-001\",\"eventType\":\"customer.created\",\"payload\":null}",
            "{\"externalEventId\":\"EVT-001\",\"eventType\":\"customer.created\",\"payload\":[]}",
            "{\"externalEventId\":\"EVT-001\",\"eventType\":\"customer.created\",\"payload\":\"text\"}",
            "{\"externalEventId\":\" \",\"eventType\":\"customer.created\",\"payload\":{}}",
            "{\"externalEventId\":\"EVT-001\",\"eventType\":\" \",\"payload\":{}}",
            "{\"externalEventId\":42,\"eventType\":\"customer.created\",\"payload\":{}}",
            "{\"externalEventId\":\"EVT-001\",\"eventType\":true,\"payload\":{}}"
    })
    void rejectsInvalidBodiesBeforeLookingUpTheSource(String request) throws Exception {
        String path = eventsPath("missing-tenant", UUID.randomUUID());
        submit(path, request).andExpect(status().isBadRequest());
    }

    @Test
    void rejectsMetadataLongerThanTheDatabaseColumns() throws Exception {
        String path = eventsPath("missing-tenant", UUID.randomUUID());
        submit(path, EVENT.replace("EVT-001", "x".repeat(201))).andExpect(status().isBadRequest());
        submit(path, EVENT.replace("customer.created", "x".repeat(101))).andExpect(status().isBadRequest());
    }

    @Test
    void rejectsJsonValuesPostgresCannotStore() throws Exception {
        String path = seedEventsPath(seedTenant());
        submit(path, EVENT.replace("Alex", "Alex\\u0000"))
                .andExpect(status().isBadRequest());
        submit(path, EVENT.replace("0.123456789012345678901", "1e131072"))
                .andExpect(status().isBadRequest());
        submit(path, EVENT).andExpect(status().isCreated());
    }

    @Test
    void commitsOneEventForConcurrentIdenticalRequests() throws Exception {
        String tenantId = seedTenant();
        String path = seedEventsPath(tenantId);
        CountDownLatch start = new CountDownLatch(1);
        Callable<MvcResult> submission = () -> {
            if (!start.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting to start ingestion");
            }
            return submit(path, EVENT).andReturn();
        };

        List<Integer> statuses = new ArrayList<>();
        List<EventReceipt> receipts = new ArrayList<>();
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<Future<MvcResult>> results = new ArrayList<>();
            for (int index = 0; index < 100; index++) {
                results.add(executor.submit(submission));
            }
            start.countDown();
            for (Future<MvcResult> result : results) {
                MvcResult response = result.get(10, TimeUnit.SECONDS);
                statuses.add(response.getResponse().getStatus());
                receipts.add(readReceipt(response));
            }
        }

        assertThat(statuses).containsOnly(200, 201).filteredOn(code -> code == 201).hasSize(1);
        assertThat(receipts).containsOnly(receipts.getFirst());
        Long count = jdbcClient.sql("SELECT COUNT(*) FROM raw_events WHERE tenant_id = :tenantId")
                .param("tenantId", tenantId).query(Long.class).single();
        assertThat(count).isEqualTo(1L);
    }

    @Test
    void databaseRejectsDirectInsertUsingAnotherTenantsSource() {
        String sourceTenant = seedTenant();
        UUID sourceId = seedSource(sourceTenant);
        String otherTenant = seedTenant();

        assertThatThrownBy(() -> jdbcClient.sql("""
                INSERT INTO raw_events (id, tenant_id, source_id, external_event_id, event_type, payload)
                VALUES (:id, :tenantId, :sourceId, 'EVT-001', 'customer.created', '{}'::jsonb)
                """)
                .param("id", UUID.randomUUID())
                .param("tenantId", otherTenant)
                .param("sourceId", sourceId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasStackTraceContaining("fk_raw_events_source");
    }

    private ResultActions submit(String path, String request) throws Exception {
        return mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(request));
    }

    private EventReceipt readReceipt(MvcResult result) {
        return jsonMapper.readValue(result.getResponse().getContentAsByteArray(), EventReceipt.class);
    }

    private ResultMatcher matchesReceipt(EventReceipt original, EventStatus currentStatus) {
        EventReceipt expected = new EventReceipt(
                original.id(), original.externalEventId(), original.eventType(), currentStatus, original.receivedAt());
        return result -> assertThat(readReceipt(result)).isEqualTo(expected);
    }

    private String seedTenant() {
        return seedTenant(UUID.randomUUID().toString());
    }

    private String seedTenant(String tenantId) {
        jdbcClient.sql("INSERT INTO tenants (id, name) VALUES (:id, 'Ingestion test tenant')")
                .param("id", tenantId).update();
        tenants.add(tenantId);
        return tenantId;
    }

    private UUID seedSource(String tenantId) {
        UUID sourceId = UUID.randomUUID();
        jdbcClient.sql("INSERT INTO sources (id, tenant_id, name, type) VALUES (:id, :tenantId, 'CRM', 'REST')")
                .param("id", sourceId).param("tenantId", tenantId).update();
        return sourceId;
    }

    private String seedEventsPath(String tenantId) {
        return eventsPath(tenantId, seedSource(tenantId));
    }

    private static String eventsPath(String tenantId, UUID sourceId) {
        return "/api/v1/tenants/" + tenantId + "/sources/" + sourceId + "/events";
    }
}
