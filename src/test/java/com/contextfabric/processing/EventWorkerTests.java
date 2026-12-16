package com.contextfabric.processing;

import java.util.UUID;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.customer.InvalidCustomerEventException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@Import(PostgresTestConfiguration.class)
class EventWorkerTests {

    @Autowired
    private EventWorker worker;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private TransactionalEventProcessingService transactionalProcessingService;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @MockitoSpyBean
    private EventProcessor processor;

    @MockitoSpyBean
    private EventWorkRepository repository;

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
    void skipsProcessorWhenNoWorkIsAvailable() {
        worker.runOnce();

        verifyNoInteractions(processor);
    }

    @Test
    void commitsClaimBeforeProcessingAndCompletesSuccessfulEvent() {
        UUID eventId = events.addEvent();
        doAnswer(invocation -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isTrue();
            TransactionTemplate independentTransaction = new TransactionTemplate(transactionManager);
            independentTransaction.setPropagationBehavior(PROPAGATION_REQUIRES_NEW);
            independentTransaction.executeWithoutResult(transaction ->
                    assertThat(events.state(eventId).status()).isEqualTo("PROCESSING"));
            return invocation.callRealMethod();
        }).when(processor).process(any(ClaimedEvent.class));

        worker.runOnce();

        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("COMPLETED");
        assertThat(state.attemptCount()).isEqualTo(1);
        assertThat(state.completedAt()).isNotNull();
        assertThat(state.leaseUntil()).isNull();
        assertThat(state.lastErrorCode()).isNull();
        assertThat(events.customer(events.sourceId, "CUS-101").orElseThrow().lastEventId()).isEqualTo(eventId);
        verify(repository).markCompleted(eventId, 1);
    }

    @Test
    void rollsBackCustomerWriteBeforeRecordingBusinessFailure() {
        UUID eventId = events.addEvent();
        doAnswer(invocation -> {
            invocation.callRealMethod();
            assertThat(events.customer(events.sourceId, "CUS-101")).isPresent();
            throw new InvalidCustomerEventException("synthetic exception details");
        }).when(processor).process(any(ClaimedEvent.class));
        doAnswer(invocation -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            assertThat(events.customer(events.sourceId, "CUS-101")).isEmpty();
            return invocation.callRealMethod();
        }).when(repository).markFailed(eventId, 1, EventWorkRepository.PROCESSING_FAILED);

        worker.runOnce();

        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("RETRY_WAIT");
        assertThat(state.lastErrorCode()).isEqualTo(EventWorkRepository.PROCESSING_FAILED);
        assertThat(state.completedAt()).isNull();
        verify(repository, never()).markCompleted(eventId, 1);
    }

    @Test
    void rejectedCompletionRollsBackInsertedCustomer() {
        UUID eventId = events.addEvent();
        ClaimedEvent claim = repository.claimNext().orElseThrow();
        events.expireLease(eventId);
        doAnswer(invocation -> {
            assertThat(events.customer(events.sourceId, "CUS-101")).isPresent();
            return invocation.callRealMethod();
        }).when(repository).markCompleted(eventId, 1);

        assertThatThrownBy(() -> transactionalProcessingService.processAndComplete(claim))
                .isInstanceOf(StaleClaimException.class);

        assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
        assertThat(events.customer(events.sourceId, "CUS-101")).isEmpty();
        assertThat(events.state(eventId).status()).isEqualTo("PROCESSING");
        verify(repository).markCompleted(eventId, 1);
    }

    @Test
    void staleClaimDoesNotRecordFailureOrCompleteAgain() {
        UUID eventId = events.addEvent();
        doReturn(false).when(repository).markCompleted(eventId, 1);

        worker.runOnce();

        assertThat(events.customer(events.sourceId, "CUS-101")).isEmpty();
        assertThat(events.state(eventId).status()).isEqualTo("PROCESSING");
        verify(repository).markCompleted(eventId, 1);
        verify(repository, never()).markFailed(eventId, 1, EventWorkRepository.PROCESSING_FAILED);
    }

    @Test
    void supersededClaimRollsBackCustomerUpdateWithoutChangingTheNewAttempt() {
        events.addEvent();
        worker.runOnce();
        var original = events.customer(events.sourceId, "CUS-101").orElseThrow();
        UUID eventId = events.addEvent(events.sourceId, "customer.updated", "CUS-101", "Taylor", "taylor@example.com", 2);
        ClaimedEvent stale = repository.claimNext().orElseThrow();
        events.expireLease(eventId);
        assertThat(repository.recoverExpiredClaims(10)).isEqualTo(1);
        events.makeRetryDue(eventId);
        ClaimedEvent current = repository.claimNext().orElseThrow();
        assertThat(current.attemptNumber()).isEqualTo(2);

        assertThatThrownBy(() -> transactionalProcessingService.processAndComplete(stale))
                .isInstanceOf(StaleClaimException.class);

        assertThat(events.customer(events.sourceId, "CUS-101")).contains(original);
        assertThat(events.state(eventId).status()).isEqualTo("PROCESSING");
        assertThat(events.state(eventId).attemptCount()).isEqualTo(2);

        transactionalProcessingService.processAndComplete(current);

        assertThat(events.customer(events.sourceId, "CUS-101").orElseThrow().lastEventId()).isEqualTo(eventId);
        assertThat(events.state(eventId).status()).isEqualTo("COMPLETED");
    }

    @Test
    void completionWriteFailureLeavesClaimForLeaseRecovery() {
        UUID eventId = events.addEvent();
        doAnswer(invocation -> {
            assertThat(events.customer(events.sourceId, "CUS-101")).isPresent();
            assertThat((Boolean) invocation.callRealMethod()).isTrue();
            jdbcClient.sql("SELECT 1 / 0").query(Integer.class).single();
            return true;
        }).when(repository).markCompleted(eventId, 1);

        worker.runOnce();

        assertThat(events.customer(events.sourceId, "CUS-101")).isEmpty();
        ProcessingTestEvents.WorkState claimed = events.state(eventId);
        assertThat(claimed.status()).isEqualTo("PROCESSING");
        assertThat(claimed.completedAt()).isNull();
        assertThat(claimed.lastErrorCode()).isNull();

        events.expireLease(eventId);
        assertThat(repository.recoverExpiredClaims(10)).isEqualTo(1);
        assertThat(events.state(eventId).status()).isEqualTo("RETRY_WAIT");
        assertThat(events.state(eventId).lastErrorCode()).isEqualTo(EventWorkRepository.LEASE_EXPIRED);
    }
}
