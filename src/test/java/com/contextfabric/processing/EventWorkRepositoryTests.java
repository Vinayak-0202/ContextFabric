package com.contextfabric.processing;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.contextfabric.PostgresTestConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import static com.contextfabric.processing.EventWorkRepository.LEASE_EXPIRED;
import static com.contextfabric.processing.EventWorkRepository.PROCESSING_FAILED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(properties = "contextfabric.processing.enabled=false")
@Import(PostgresTestConfiguration.class)
class EventWorkRepositoryTests {

    @Autowired
    private EventWorkRepository repository;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private PlatformTransactionManager transactionManager;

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
    void emptyQueueHasNoClaim() {
        assertThat(repository.claimNext()).isEmpty();
    }

    @Test
    void claimsNewEventAndEstablishesFirstLease() {
        UUID eventId = events.addEvent();

        ClaimedEvent claim = repository.claimNext().orElseThrow();

        assertThat(claim.id()).isEqualTo(eventId);
        assertThat(claim.tenantId()).isEqualTo(events.tenantId);
        assertThat(claim.sourceId()).isEqualTo(events.sourceId);
        assertThat(claim.eventType()).isEqualTo("customer.created");
        assertThat(claim.payload().get("customerId").stringValue()).isEqualTo("CUS-101");
        assertThat(claim.attemptNumber()).isEqualTo(1);
        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("PROCESSING");
        assertThat(state.attemptCount()).isEqualTo(1);
        assertThat(claim.leaseUntil()).isEqualTo(state.leaseUntil().toInstant());
        assertThat(repository.claimNext()).isEmpty();
    }

    @Test
    void backsOffAfterFailureAndDeadLettersThirdFailure() {
        UUID eventId = events.addEvent();
        assertThat(repository.claimNext().orElseThrow().attemptNumber()).isEqualTo(1);

        assertBackoff(eventId, 1, 5);
        events.deferRetry(eventId);
        assertThat(repository.claimNext()).isEmpty();
        events.makeRetryDue(eventId);
        assertThat(repository.claimNext().orElseThrow().attemptNumber()).isEqualTo(2);

        assertBackoff(eventId, 2, 10);
        events.makeRetryDue(eventId);
        assertThat(repository.claimNext().orElseThrow().attemptNumber()).isEqualTo(3);
        assertThat(repository.markFailed(eventId, 3, PROCESSING_FAILED)).isTrue();
        ProcessingTestEvents.WorkState terminal = events.state(eventId);
        assertThat(terminal.status()).isEqualTo("DEAD_LETTER");
        assertThat(terminal.attemptCount()).isEqualTo(3);
        assertThat(terminal.lastErrorCode()).isEqualTo(PROCESSING_FAILED);
        assertThat(terminal.leaseUntil()).isNull();
        assertThat(repository.claimNext()).isEmpty();
    }

    @Test
    void recoversExpiredClaimsInBatchesAndFencesOldAttempts() {
        UUID firstId = events.addEvent();
        UUID secondId = events.addEvent();
        assertThat(repository.claimNext().orElseThrow().id()).isEqualTo(firstId);
        assertThat(repository.claimNext().orElseThrow().id()).isEqualTo(secondId);
        assertThat(repository.recoverExpiredClaims(1)).isZero();

        events.expireLease(firstId);
        assertThat(repository.markCompleted(firstId, 1)).isFalse();
        assertThat(repository.markFailed(firstId, 1, PROCESSING_FAILED)).isFalse();
        assertThat(repository.recoverExpiredClaims(1)).isEqualTo(1);
        ProcessingTestEvents.WorkState recovered = events.state(firstId);
        assertThat(recovered.status()).isEqualTo("RETRY_WAIT");
        assertThat(recovered.attemptCount()).isEqualTo(1);
        assertThat(recovered.lastErrorCode()).isEqualTo(LEASE_EXPIRED);
        assertThat(recovered.leaseUntil()).isNull();

        events.makeRetryDue(firstId);
        ClaimedEvent retry = repository.claimNext().orElseThrow();
        assertThat(retry.id()).isEqualTo(firstId);
        assertThat(retry.attemptNumber()).isEqualTo(2);
        assertThat(repository.markCompleted(firstId, 1)).isFalse();
        assertThat(repository.markFailed(firstId, 1, PROCESSING_FAILED)).isFalse();
        assertThat(events.state(firstId).status()).isEqualTo("PROCESSING");

        events.expireLease(firstId);
        events.expireLease(secondId);
        assertThat(repository.recoverExpiredClaims(1)).isEqualTo(1);
        assertThat(repository.recoverExpiredClaims(1)).isEqualTo(1);
        assertThat(repository.recoverExpiredClaims(1)).isZero();
    }

    @Test
    void deadLettersExpiredFinalClaim() {
        UUID eventId = events.addEvent();
        for (int attempt = 1; attempt < 3; attempt++) {
            assertThat(repository.claimNext().orElseThrow().attemptNumber()).isEqualTo(attempt);
            assertThat(repository.markFailed(eventId, attempt, PROCESSING_FAILED)).isTrue();
            events.makeRetryDue(eventId);
        }
        assertThat(repository.claimNext().orElseThrow().attemptNumber()).isEqualTo(3);
        events.expireLease(eventId);

        assertThat(repository.recoverExpiredClaims(10)).isEqualTo(1);
        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("DEAD_LETTER");
        assertThat(state.attemptCount()).isEqualTo(3);
        assertThat(state.lastErrorCode()).isEqualTo(LEASE_EXPIRED);
        assertThat(state.leaseUntil()).isNull();
        assertThat(repository.claimNext()).isEmpty();
    }

    @Test
    void competingClaimerSkipsLockAndRollbackRestoresFirstAttempt() {
        UUID firstId = events.addEvent();
        UUID secondId = events.addEvent();
        try (var executor = Executors.newSingleThreadExecutor()) {
            new TransactionTemplate(transactionManager).executeWithoutResult(transaction -> {
                assertThat(repository.claimNext().orElseThrow().id()).isEqualTo(firstId);

                Optional<ClaimedEvent> competing = CompletableFuture.supplyAsync(repository::claimNext, executor)
                        .orTimeout(5, TimeUnit.SECONDS).join();
                assertThat(competing.orElseThrow().id()).isEqualTo(secondId);
                transaction.setRollbackOnly();
            });
        }

        assertThat(events.state(firstId).status()).isEqualTo("RECEIVED");
        assertThat(events.state(firstId).attemptCount()).isZero();
        ClaimedEvent restored = repository.claimNext().orElseThrow();
        assertThat(restored.id()).isEqualTo(firstId);
        assertThat(restored.attemptNumber()).isEqualTo(1);
    }

    @Test
    void rejectsUnsupportedDiagnosticCodes() {
        UUID eventId = events.addEvent();
        repository.claimNext().orElseThrow();

        assertThatThrownBy(() -> repository.markFailed(eventId, 1, "arbitrary diagnostic"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported event processing error code");
        assertThat(events.state(eventId).status()).isEqualTo("PROCESSING");
        assertThat(events.state(eventId).lastErrorCode()).isNull();
    }

    private void assertBackoff(UUID eventId, int attempt, int delaySeconds) {
        OffsetDateTime before = events.databaseNow();
        assertThat(repository.markFailed(eventId, attempt, PROCESSING_FAILED)).isTrue();
        ProcessingTestEvents.WorkState state = events.state(eventId);
        assertThat(state.status()).isEqualTo("RETRY_WAIT");
        assertThat(state.lastErrorCode()).isEqualTo(PROCESSING_FAILED);
        assertThat(state.leaseUntil()).isNull();
        assertThat(state.availableAt()).isBetween(before.plusSeconds(delaySeconds),
                events.databaseNow().plusSeconds(delaySeconds));
    }
}
