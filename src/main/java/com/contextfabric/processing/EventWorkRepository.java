package com.contextfabric.processing;

import java.util.Optional;
import java.util.UUID;

public interface EventWorkRepository {

    String PROCESSING_FAILED = "PROCESSING_FAILED";
    String LEASE_EXPIRED = "LEASE_EXPIRED";

    Optional<ClaimedEvent> claimNext();

    boolean markCompleted(UUID eventId, int attemptNumber);

    boolean markFailed(UUID eventId, int attemptNumber, String errorCode);

    int recoverExpiredClaims(int batchSize);
}
