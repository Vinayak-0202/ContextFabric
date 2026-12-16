package com.contextfabric.processing;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

@Component
public class EventWorker {

    private static final Logger LOGGER = LoggerFactory.getLogger(EventWorker.class);

    private final EventWorkRepository repository;
    private final TransactionalEventProcessingService transactionalProcessingService;

    public EventWorker(EventWorkRepository repository, TransactionalEventProcessingService transactionalProcessingService) {
        this.repository = repository;
        this.transactionalProcessingService = transactionalProcessingService;
    }

    public void runOnce() {
        repository.claimNext().ifPresent(this::processClaim);
    }

    private void processClaim(ClaimedEvent event) {
        try {
            transactionalProcessingService.processAndComplete(event);
        } catch (InvalidBusinessEventException failure) {
            if (!repository.markFailed(event.id(), event.attemptNumber(), EventWorkRepository.PROCESSING_FAILED)) {
                LOGGER.warn("Could not record failure for event {} attempt {}", event.id(), event.attemptNumber());
            }
        } catch (StaleClaimException failure) {
            LOGGER.warn("Lost ownership of event {} attempt {}", event.id(), event.attemptNumber());
        } catch (DataAccessException | TransactionException failure) {
            LOGGER.error("Processing transaction failed for event {} attempt {}. Claim left for lease recovery ({})",
                    event.id(), event.attemptNumber(), failure.getClass().getSimpleName());
        }
    }
}
