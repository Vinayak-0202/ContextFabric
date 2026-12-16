package com.contextfabric.identity;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.IngestionService;
import com.contextfabric.processing.EventWorker;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@Import(PostgresTestConfiguration.class)
@AutoConfigureMockMvc
class IdentityApiTests {

    private static final String EMAIL = "alex@example.com";

    @Autowired
    private MockMvc mvc;

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private JsonMapper json;

    @Autowired
    private IngestionService ingestion;

    @Autowired
    private EventWorker worker;

    @Autowired
    private IdentityService service;

    @MockitoSpyBean
    private IdentityRepository identities;

    private final List<String> tenants = new ArrayList<>();
    private String tenantId;

    @BeforeEach
    void setUp() {
        tenantId = addTenant();
    }

    @AfterEach
    void cleanUp() {
        for (String id : tenants) {
            for (String table : List.of("customer_identity_mappings", "canonical_customers", "customers",
                    "raw_events", "sources")) {
                jdbc.sql("DELETE FROM " + table + " WHERE tenant_id = :tenant").param("tenant", id).update();
            }
            jdbc.sql("DELETE FROM tenants WHERE id = :tenant").param("tenant", id).update();
        }
    }

    @Test
    void readsSourceProjectionOnlyThroughItsTenantAndSource() throws Exception {
        UUID sourceId = addSource(tenantId);
        Projection customer = project(tenantId, sourceId, "CUS-101", "Alex Smith", 5);

        mvc.perform(get(sourceCustomerPath(tenantId, sourceId, customer.id())))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(customer.id().toString()))
                .andExpect(jsonPath("$.sourceVersion").value(5))
                .andExpect(jsonPath("$.lastEventId").value(customer.eventId().toString()))
                .andExpect(jsonPath("$.createdAt").isString())
                .andExpect(jsonPath("$.updatedAt").isString());
        mvc.perform(get(sourceCustomerPath(tenantId, addSource(tenantId), customer.id())))
                .andExpect(status().isNotFound());
        mvc.perform(get(sourceCustomerPath(addTenant(), sourceId, customer.id())))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void explicitlyLinksTwoSourcesAndReadsTheirLatestSnapshotsInSourceOrder() throws Exception {
        UUID crmSource = addSource(tenantId);
        UUID commerceSource = addSource(tenantId);
        Projection crm = project(tenantId, crmSource, "CUS-101", "Alex Smith", 5);
        Projection commerce = project(tenantId, commerceSource, "BUY-501", "Alex S.", 2);
        UUID canonical = createGroup(tenantId, crm.id());
        String context = canonicalPath(tenantId) + "/" + canonical;

        mvc.perform(get(context)).andExpect(status().isOk()).andExpect(jsonPath("$.identities.length()").value(1));
        assertThat(identities.findMapping(tenantId, commerce.id())).isEmpty();

        link(tenantId, canonical, commerce.id(), "CASE-002")
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.evidenceType").value("MANUAL_CONFIRMED"));

        Projection updatedCrm = project(tenantId, crmSource, "CUS-101", "Alex Taylor", 6);
        assertThat(updatedCrm.id()).isEqualTo(crm.id());
        assertThat(identities.findMapping(tenantId, crm.id()).orElseThrow().canonicalCustomerId()).isEqualTo(canonical);
        int crmIndex = crmSource.toString().compareTo(commerceSource.toString()) < 0 ? 0 : 1;
        String crmJson = "$.identities[" + crmIndex + "]";
        String commerceJson = "$.identities[" + (1 - crmIndex) + "]";

        mvc.perform(get(context)).andExpect(status().isOk())
                .andExpect(jsonPath("$.canonicalCustomerId").value(canonical.toString()))
                .andExpect(jsonPath("$.tenantId").value(tenantId))
                .andExpect(jsonPath("$.identities.length()").value(2))
                .andExpect(jsonPath(crmJson + ".sourceCustomerId").value(crm.id().toString()))
                .andExpect(jsonPath(crmJson + ".sourceId").value(crmSource.toString()))
                .andExpect(jsonPath(crmJson + ".externalCustomerId").value("CUS-101"))
                .andExpect(jsonPath(crmJson + ".name").value("Alex Taylor"))
                .andExpect(jsonPath(crmJson + ".email").value(EMAIL))
                .andExpect(jsonPath(crmJson + ".sourceVersion").value(6))
                .andExpect(jsonPath(crmJson + ".lastEventId").value(updatedCrm.eventId().toString()))
                .andExpect(jsonPath(crmJson + ".updatedAt").isString())
                .andExpect(jsonPath(crmJson + ".linkedAt").isString())
                .andExpect(jsonPath(commerceJson + ".sourceCustomerId").value(commerce.id().toString()))
                .andExpect(jsonPath(commerceJson + ".externalCustomerId").value("BUY-501"))
                .andExpect(jsonPath(commerceJson + ".name").value("Alex S."))
                .andExpect(jsonPath(commerceJson + ".sourceVersion").value(2));
    }

    @Test
    void repeatedCreateAndLinkReturnOriginalGroupAndEvidence() throws Exception {
        UUID sourceId = addSource(tenantId);
        Projection first = project(tenantId, sourceId, "C-1", "First", 1);
        Projection second = project(tenantId, sourceId, "C-2", "Second", 1);
        var created = create(tenantId, first.id(), "CASE-001").andExpect(status().isCreated()).andReturn();
        UUID canonical = UUID.fromString(JsonPath.read(created.getResponse().getContentAsString(), "$.id"));
        assertThat(created.getResponse().getHeader("Location"))
                .isEqualTo("http://localhost" + canonicalPath(tenantId) + "/" + canonical);

        create(tenantId, first.id(), "CASE-DIFFERENT").andExpect(status().isOk())
                .andExpect(content().json(created.getResponse().getContentAsString()));
        assertThat(identities.findMapping(tenantId, first.id()).orElseThrow().evidenceRef()).isEqualTo("CASE-001");
        var linked = link(tenantId, canonical, second.id(), "CASE-002").andExpect(status().isCreated()).andReturn();

        link(tenantId, canonical, second.id(), "CASE-DIFFERENT").andExpect(status().isOk())
                .andExpect(content().json(linked.getResponse().getContentAsString()));
        create(tenantId, second.id(), "CASE-003").andExpect(status().isOk())
                .andExpect(content().json(created.getResponse().getContentAsString()));
        assertThat(groupCount()).isEqualTo(1);
    }

    @Test
    void wrongTenantResourcesReturnNotFoundAndDatabaseRejectsBothCrossTenantReferences() throws Exception {
        String otherTenant = addTenant();
        UUID source = addSource(tenantId);
        Projection local = project(tenantId, source, "LOCAL", "Local", 1);
        Projection unlinked = project(tenantId, source, "UNLINKED", "Unlinked", 1);
        Projection other = project(otherTenant, addSource(otherTenant), "OTHER", "Other", 1);
        UUID canonical = createGroup(tenantId, local.id());
        UUID otherCanonical = createGroup(otherTenant, other.id());

        mvc.perform(get(canonicalPath(tenantId) + "/" + otherCanonical)).andExpect(status().isNotFound());
        create(tenantId, other.id(), "CASE-X").andExpect(status().isNotFound());
        link(tenantId, canonical, other.id(), "CASE-X").andExpect(status().isNotFound());
        link(tenantId, otherCanonical, unlinked.id(), "CASE-X").andExpect(status().isNotFound());
        assertThatThrownBy(() -> identities.insertMapping(tenantId, other.id(), canonical, "CASE-X"))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("fk_identity_source_customer");
        assertThatThrownBy(() -> identities.insertMapping(tenantId, unlinked.id(), otherCanonical, "CASE-X"))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("fk_identity_canonical_customer");
    }

    @Test
    void distinguishesAnEmptyGroupFromAnUnknownGroup() throws Exception {
        UUID empty = identities.createCanonicalCustomer(tenantId, UUID.randomUUID()).id();

        mvc.perform(get(canonicalPath(tenantId) + "/" + empty))
                .andExpect(status().isOk()).andExpect(jsonPath("$.identities").isEmpty());
        mvc.perform(get(canonicalPath(tenantId) + "/" + UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "\" \"", "12", "[]", "\"\\u0000\""})
    void rejectsInvalidEvidenceOnCreateAndLink(String value) throws Exception {
        UUID customerId = UUID.randomUUID();
        mvc.perform(post(canonicalPath(tenantId)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sourceCustomerId\":\"%s\",\"evidenceRef\":%s}".formatted(customerId, value)))
                .andExpect(status().isBadRequest());
        mvc.perform(put(linkPath(tenantId, UUID.randomUUID(), customerId)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"evidenceRef\":%s}".formatted(value)))
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectsMissingIdsAndOversizedEvidence() throws Exception {
        mvc.perform(post(canonicalPath(tenantId)).contentType(MediaType.APPLICATION_JSON)
                        .content("{\"evidenceRef\":\"CASE-001\"}"))
                .andExpect(status().isBadRequest());
        mvc.perform(get(canonicalPath(tenantId) + "/not-a-uuid")).andExpect(status().isBadRequest());
        create(tenantId, UUID.randomUUID(), "X".repeat(201)).andExpect(status().isBadRequest());
        link(tenantId, UUID.randomUUID(), UUID.randomUUID(), "X".repeat(201)).andExpect(status().isBadRequest());
    }

    @Test
    void concurrentCreatesCommitOneGroupAndOneMapping() throws Exception {
        Projection source = project(tenantId, addSource(tenantId), "C-1", "First", 1);

        var responses = concurrently(
                () -> create(tenantId, source.id(), "CASE-001").andReturn().getResponse(),
                () -> create(tenantId, source.id(), "CASE-002").andReturn().getResponse());

        assertThat(responses).extracting(response -> response.getStatus()).containsExactlyInAnyOrder(201, 200);
        String firstId = JsonPath.read(responses.getFirst().getContentAsString(), "$.id");
        String secondId = JsonPath.read(responses.getLast().getContentAsString(), "$.id");
        assertThat(firstId).isEqualTo(secondId);
        assertThat(identities.findMapping(tenantId, source.id()).orElseThrow().canonicalCustomerId().toString())
                .isEqualTo(firstId);
        assertThat(groupCount()).isEqualTo(1);
    }

    @Test
    void competingLinksAcceptOneTargetAndRejectTheOther() throws Exception {
        UUID source = addSource(tenantId);
        UUID firstGroup = createGroup(tenantId, project(tenantId, source, "C-1", "First", 1).id());
        UUID secondGroup = createGroup(tenantId, project(tenantId, source, "C-2", "Second", 1).id());
        Projection unlinked = project(tenantId, source, "C-3", "Third", 1);

        var responses = concurrently(
                () -> link(tenantId, firstGroup, unlinked.id(), "CASE-001").andReturn().getResponse(),
                () -> link(tenantId, secondGroup, unlinked.id(), "CASE-002").andReturn().getResponse());

        assertThat(responses).extracting(response -> response.getStatus()).containsExactlyInAnyOrder(201, 409);
        UUID winner = responses.getFirst().getStatus() == 201 ? firstGroup : secondGroup;
        assertThat(identities.findMapping(tenantId, unlinked.id()).orElseThrow().canonicalCustomerId()).isEqualTo(winner);
        assertThat(groupCount()).isEqualTo(2);
        var conflict = responses.stream().filter(response -> response.getStatus() == 409).findFirst().orElseThrow();
        assertThat(conflict.getContentType()).startsWith(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
    }

    @Test
    void failureAfterGroupInsertRollsBackBeforeRetry() {
        Projection source = project(tenantId, addSource(tenantId), "C-1", "First", 1);
        doAnswer(invocation -> {
            assertThat(groupCount()).isEqualTo(1);
            throw new DataAccessResourceFailureException("Simulated mapping failure");
        }).when(identities).insertMapping(eq(tenantId), eq(source.id()), any(UUID.class), eq("CASE-FAIL"));

        assertThatThrownBy(() -> service.create(tenantId, new CreateCanonicalCustomerRequest(source.id(), "CASE-FAIL")))
                .isInstanceOf(DataAccessResourceFailureException.class);
        assertThat(groupCount()).isZero();
        assertThat(identities.findMapping(tenantId, source.id())).isEmpty();
        assertThat(service.create(tenantId, new CreateCanonicalCustomerRequest(source.id(), "CASE-RETRY")).created())
                .isTrue();
        assertThat(groupCount()).isEqualTo(1);
    }

    private ResultActions create(String tenant, UUID customerId, String evidenceRef) throws Exception {
        String body = json.createObjectNode().put("sourceCustomerId", customerId.toString())
                .put("evidenceRef", evidenceRef).toString();
        return mvc.perform(post(canonicalPath(tenant)).contentType(MediaType.APPLICATION_JSON).content(body));
    }

    private UUID createGroup(String tenant, UUID customerId) throws Exception {
        var response = create(tenant, customerId, "CASE-001").andExpect(status().isCreated()).andReturn().getResponse();
        return UUID.fromString(JsonPath.read(response.getContentAsString(), "$.id"));
    }

    private ResultActions link(String tenant, UUID canonical, UUID customerId, String evidenceRef) throws Exception {
        String body = json.createObjectNode().put("evidenceRef", evidenceRef).toString();
        return mvc.perform(put(linkPath(tenant, canonical, customerId)).contentType(MediaType.APPLICATION_JSON).content(body));
    }

    private static <T> List<T> concurrently(Callable<T> first, Callable<T> second) throws Exception {
        CyclicBarrier start = new CyclicBarrier(2);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var firstResult = executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return first.call();
            });
            var secondResult = executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return second.call();
            });
            return List.of(firstResult.get(15, TimeUnit.SECONDS), secondResult.get(15, TimeUnit.SECONDS));
        }
    }

    private String addTenant() {
        String id = UUID.randomUUID().toString();
        jdbc.sql("INSERT INTO tenants (id, name) VALUES (:id, 'Identity test tenant')").param("id", id).update();
        tenants.add(id);
        return id;
    }

    private UUID addSource(String tenant) {
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO sources (id, tenant_id, name, type) VALUES (:id, :tenant, 'Test source', 'REST')")
                .param("id", id).param("tenant", tenant).update();
        return id;
    }

    private Projection project(String tenant, UUID source, String externalId, String name, long version) {
        var payload = json.createObjectNode().put("customerId", externalId).put("name", name)
                .put("email", EMAIL).put("sourceVersion", version);
        var request = new IngestEventRequest(UUID.randomUUID().toString(), "customer.updated", payload);
        UUID eventId = ingestion.ingest(tenant, source, request).receipt().id();
        worker.runOnce();
        UUID id = jdbc.sql("""
                SELECT id FROM customers WHERE tenant_id = :tenant AND source_id = :source AND external_customer_id = :externalId
                """).param("tenant", tenant).param("source", source).param("externalId", externalId)
                .query(UUID.class).single();
        return new Projection(id, eventId);
    }

    private long groupCount() {
        return jdbc.sql("SELECT count(*) FROM canonical_customers WHERE tenant_id = :tenant")
                .param("tenant", tenantId).query(Long.class).single();
    }

    private static String canonicalPath(String tenant) {
        return "/api/v1/tenants/" + tenant + "/canonical-customers";
    }

    private static String linkPath(String tenant, UUID canonical, UUID customerId) {
        return canonicalPath(tenant) + "/" + canonical + "/identities/" + customerId;
    }

    private static String sourceCustomerPath(String tenant, UUID source, UUID customerId) {
        return "/api/v1/tenants/" + tenant + "/sources/" + source + "/customers/" + customerId;
    }

    private record Projection(UUID id, UUID eventId) {}
}
