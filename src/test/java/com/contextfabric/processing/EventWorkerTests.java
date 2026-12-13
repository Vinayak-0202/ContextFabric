package com.contextfabric.processing;

import java.util.UUID;

import com.contextfabric.PostgresTestConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verifyNoInteractions;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
class EventWorkerTests {

    @Autowired
    private EventWorker worker;

    @Autowired
    private JdbcClient jdbcClient;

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
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            assertThat(events.state(eventId).status()).isEqualTo("PROCESSING");
            return invocation.callRealMethod();
        }).when(processor).process(any(ClaimedEvent.class));

        worker.runOnce();

        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("COMPLETED");
        assertThat(state.attemptCount()).isEqualTo(1);
        assertThat(state.completedAt()).isNotNull();
        assertThat(state.leaseUntil()).isNull();
        assertThat(state.lastErrorCode()).isNull();
    }

    @Test
    void recordsOnlyAllowlistedCodeWhenProcessorFails() {
        UUID eventId = events.addEvent();
        doThrow(new IllegalStateException("synthetic exception details"))
                .when(processor).process(any(ClaimedEvent.class));

        worker.runOnce();

        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("RETRY_WAIT");
        assertThat(state.lastErrorCode()).isEqualTo(EventWorkRepository.PROCESSING_FAILED);
        assertThat(state.completedAt()).isNull();
    }

    @Test
    void completionWriteFailureLeavesClaimForLeaseRecovery() {
        UUID eventId = events.addEvent();
        doThrow(new DataAccessResourceFailureException("database unavailable"))
                .when(repository).markCompleted(eventId, 1);

        assertThatThrownBy(worker::runOnce).isInstanceOf(DataAccessResourceFailureException.class);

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
