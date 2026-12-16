package com.contextfabric.processing;

import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.customer.Customer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@Import(PostgresTestConfiguration.class)
class CustomerProjectionTests {

    private static final String CUSTOMER_ID = "CUS-101";
    private static final String EMAIL = "alex@example.com";

    @Autowired
    private EventWorker worker;

    @Autowired
    private TransactionalEventProcessingService transactionalProcessingService;

    @Autowired
    private EventWorkRepository workRepository;

    @Autowired
    private JdbcClient jdbcClient;

    private ProcessingTestEvents events;

    @BeforeEach
    void setUp() {
        events = new ProcessingTestEvents(jdbcClient);
    }

    @AfterEach
    void cleanUp() {
        events.close();
    }

    @Test
    void createsCustomerAndRecordsSourceEvent() {
        UUID eventId = events.addEvent();

        worker.runOnce();

        Customer customer = currentCustomer();
        assertThat(customer.id()).isNotNull();
        assertThat(customer.tenantId()).isEqualTo(events.tenantId);
        assertThat(customer.sourceId()).isEqualTo(events.sourceId);
        assertThat(customer.externalCustomerId()).isEqualTo(CUSTOMER_ID);
        assertThat(customer.name()).isEqualTo("Alex");
        assertThat(customer.email()).isEqualTo(EMAIL);
        assertThat(customer.sourceVersion()).isEqualTo(1);
        assertThat(customer.lastEventId()).isEqualTo(eventId);
        assertThat(customer.createdAt()).isNotNull();
        assertThat(customer.updatedAt()).isEqualTo(customer.createdAt());
        assertThat(events.state(eventId).status()).isEqualTo("COMPLETED");
    }

    @Test
    void newerSnapshotUpdatesCustomerWithoutChangingUuid() {
        events.addEvent();
        worker.runOnce();
        Customer original = currentCustomer();
        String name = "T".repeat(200);
        String email = "a".repeat(308) + "@example.com";
        UUID newer = events.addEvent(events.sourceId, "customer.updated", CUSTOMER_ID, name, email, 2);

        worker.runOnce();

        Customer customer = currentCustomer();
        assertThat(customer.id()).isEqualTo(original.id());
        assertThat(customer.name()).isEqualTo(name);
        assertThat(customer.email()).isEqualTo(email);
        assertThat(customer.sourceVersion()).isEqualTo(2);
        assertThat(customer.lastEventId()).isEqualTo(newer);
        assertThat(customer.createdAt()).isEqualTo(original.createdAt());
        assertThat(customer.updatedAt()).isAfter(original.updatedAt());
        assertThat(events.state(newer).status()).isEqualTo("COMPLETED");
    }

    @Test
    void olderSnapshotCompletesWithoutChangingCustomerOrProvenance() {
        addUpdate("Taylor", 2);
        worker.runOnce();
        Customer before = currentCustomer();
        UUID older = events.addEvent();

        worker.runOnce();

        assertThat(currentCustomer()).isEqualTo(before);
        assertThat(events.state(older).status()).isEqualTo("COMPLETED");
    }

    @Test
    void equalVersionWithEqualContentCompletesWithoutChangingProvenance() {
        events.addEvent();
        worker.runOnce();
        Customer before = currentCustomer();
        UUID duplicate = addUpdate("Alex", 1);

        worker.runOnce();

        assertThat(currentCustomer()).isEqualTo(before);
        assertThat(events.state(duplicate).status()).isEqualTo("COMPLETED");
    }

    @Test
    void equalVersionWithDifferentContentUsesBoundedRetries() {
        events.addEvent();
        worker.runOnce();
        Customer before = currentCustomer();
        UUID conflict = addUpdate("Taylor", 1);

        for (int attempt = 1; attempt < RetryPolicy.MAX_ATTEMPTS; attempt++) {
            worker.runOnce();
            assertThat(events.state(conflict).status()).isEqualTo("RETRY_WAIT");
            events.makeRetryDue(conflict);
        }
        worker.runOnce();

        assertThat(currentCustomer()).isEqualTo(before);
        assertThat(events.state(conflict).status()).isEqualTo("DEAD_LETTER");
        assertThat(events.state(conflict).attemptCount()).isEqualTo(RetryPolicy.MAX_ATTEMPTS);
        assertThat(events.state(conflict).lastErrorCode()).isEqualTo(EventWorkRepository.PROCESSING_FAILED);
    }

    @Test
    void sameExternalIdentityAcrossTenantsCreatesSeparateCustomers() {
        try (ProcessingTestEvents otherTenant = new ProcessingTestEvents(jdbcClient)) {
            UUID first = events.addEvent();
            UUID second = otherTenant.addEvent();

            worker.runOnce();
            worker.runOnce();

            Customer firstCustomer = currentCustomer();
            Customer secondCustomer = otherTenant.customer(otherTenant.sourceId, CUSTOMER_ID).orElseThrow();
            assertThat(secondCustomer.id()).isNotEqualTo(firstCustomer.id());
            assertThat(firstCustomer.lastEventId()).isEqualTo(first);
            assertThat(secondCustomer.lastEventId()).isEqualTo(second);
        }
    }

    @Test
    void sameExternalIdentityAcrossSourcesCreatesSeparateCustomers() {
        UUID otherSource = events.addSource();
        UUID first = events.addEvent();
        UUID second = events.addEvent(otherSource, "customer.created", CUSTOMER_ID, "Taylor", EMAIL, 1);

        worker.runOnce();
        worker.runOnce();

        Customer firstCustomer = currentCustomer();
        Customer secondCustomer = events.customer(otherSource, CUSTOMER_ID).orElseThrow();
        assertThat(secondCustomer.id()).isNotEqualTo(firstCustomer.id());
        assertThat(firstCustomer.lastEventId()).isEqualTo(first);
        assertThat(secondCustomer.lastEventId()).isEqualTo(second);
    }

    @Test
    void rejectsProvenanceFromAnotherSource() {
        UUID otherSource = events.addSource();
        UUID firstEvent = events.addEvent();
        UUID otherEvent = events.addEvent(otherSource, "customer.created", CUSTOMER_ID, "Taylor", EMAIL, 1);
        worker.runOnce();
        worker.runOnce();

        assertThatThrownBy(() -> jdbcClient.sql("UPDATE customers SET last_event_id = :other WHERE id = :id")
                .param("other", otherEvent).param("id", currentCustomer().id()).update())
                .isInstanceOf(DataIntegrityViolationException.class);
        assertThat(currentCustomer().lastEventId()).isEqualTo(firstEvent);
    }

    @Test
    void missingRequiredFieldsLeaveNoCustomer() {
        UUID incomplete = events.addEvent(events.sourceId, "customer.created", "{\"customerId\":\"CUS-101\"}");

        worker.runOnce();

        assertThat(events.customer(events.sourceId, CUSTOMER_ID)).isEmpty();
        assertThat(events.state(incomplete).status()).isEqualTo("RETRY_WAIT");
        assertThat(events.state(incomplete).lastErrorCode()).isEqualTo(EventWorkRepository.PROCESSING_FAILED);
    }

    @Test
    void unsupportedEventTypeFailsEvenWithAValidCustomerPayload() {
        UUID unsupported = events.addEvent(events.sourceId, "order.created", CUSTOMER_ID, "Alex", EMAIL, 1);

        worker.runOnce();

        assertThat(events.customer(events.sourceId, CUSTOMER_ID)).isEmpty();
        assertThat(events.state(unsupported).status()).isEqualTo("RETRY_WAIT");
        assertThat(events.state(unsupported).lastErrorCode()).isEqualTo(EventWorkRepository.PROCESSING_FAILED);
    }

    @Test
    void concurrentVersionsConvergeOnTheNewerSnapshot() throws Exception {
        UUID first = events.addEvent();
        UUID newer = addUpdate("Taylor", 2);
        ClaimedEvent firstClaim = workRepository.claimNext().orElseThrow();
        ClaimedEvent secondClaim = workRepository.claimNext().orElseThrow();
        CyclicBarrier start = new CyclicBarrier(2);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var firstTask = executor.submit(() -> processAtBarrier(firstClaim, start));
            var secondTask = executor.submit(() -> processAtBarrier(secondClaim, start));
            firstTask.get(15, TimeUnit.SECONDS);
            secondTask.get(15, TimeUnit.SECONDS);
        }

        assertThat(currentCustomer().sourceVersion()).isEqualTo(2);
        assertThat(currentCustomer().name()).isEqualTo("Taylor");
        assertThat(currentCustomer().lastEventId()).isEqualTo(newer);
        assertThat(events.state(first).status()).isEqualTo("COMPLETED");
        assertThat(events.state(newer).status()).isEqualTo("COMPLETED");
    }

    @Test
    void eightWorkersCompleteOneHundredDistinctEventsOnTheirFirstAttempts() throws Exception {
        List<UUID> ids = IntStream.range(0, 100)
                .mapToObj(number -> events.addEvent(events.sourceId, "customer.created", "CUS-" + number, "Alex", EMAIL, 1))
                .toList();
        Callable<Void> processOne = () -> {
            worker.runOnce();
            return null;
        };

        try (var executor = Executors.newFixedThreadPool(8)) {
            for (var result : executor.invokeAll(Collections.nCopies(ids.size(), processOne), 25, TimeUnit.SECONDS)) {
                result.get();
            }
        }

        assertThat(ids).allSatisfy(id -> {
            ProcessingTestEvents.WorkState state = events.state(id);
            assertThat(state.status()).isEqualTo("COMPLETED");
            assertThat(state.attemptCount()).isEqualTo(1);
            assertThat(state.lastErrorCode()).isNull();
        });
        long count = jdbcClient.sql("SELECT count(*) FROM customers WHERE tenant_id = :tenant")
                .param("tenant", events.tenantId).query(Long.class).single();
        assertThat(count).isEqualTo(ids.size());
    }

    private UUID addUpdate(String name, long version) {
        return events.addEvent(events.sourceId, "customer.updated", CUSTOMER_ID, name, EMAIL, version);
    }

    private Customer currentCustomer() {
        return events.customer(events.sourceId, CUSTOMER_ID).orElseThrow();
    }

    private Void processAtBarrier(ClaimedEvent claim, CyclicBarrier start) throws Exception {
        start.await(5, TimeUnit.SECONDS);
        transactionalProcessingService.processAndComplete(claim);
        return null;
    }
}
