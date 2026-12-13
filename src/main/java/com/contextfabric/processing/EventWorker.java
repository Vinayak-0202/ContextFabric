package com.contextfabric.processing;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class EventWorker {

    private static final Logger LOGGER = LoggerFactory.getLogger(EventWorker.class);

    private final EventWorkRepository repository;
    private final EventProcessor processor;

    public EventWorker(EventWorkRepository repository, EventProcessor processor) {
        this.repository = repository;
        this.processor = processor;
    }

    public void runOnce() {
        repository.claimNext().ifPresent(this::processClaim);
    }

    private void processClaim(ClaimedEvent event) {
        try {
            processor.process(event);
        } catch (RuntimeException failure) {
            if (!repository.markFailed(event.id(), event.attemptNumber(), EventWorkRepository.PROCESSING_FAILED)) {
                LOGGER.warn("Could not record failure for event {} attempt {}", event.id(), event.attemptNumber());
            }
            return;
        }

        // A database failure here leaves the claim for lease recovery.
        if (!repository.markCompleted(event.id(), event.attemptNumber())) {
            LOGGER.warn("Could not record completion for event {} attempt {}", event.id(), event.attemptNumber());
        }
    }
}
