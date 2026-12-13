package com.contextfabric.processing;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "contextfabric.processing.enabled", havingValue = "true")
public class ProcessingScheduler {

    private static final int RECOVERY_BATCH_SIZE = 50;

    private final EventWorker worker;
    private final EventWorkRepository repository;

    public ProcessingScheduler(EventWorker worker, EventWorkRepository repository) {
        this.worker = worker;
        this.repository = repository;
    }

    @Scheduled(fixedDelay = 1000)
    public void poll() {
        repository.recoverExpiredClaims(RECOVERY_BATCH_SIZE);
        worker.runOnce();
    }
}
