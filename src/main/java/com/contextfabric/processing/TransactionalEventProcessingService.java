package com.contextfabric.processing;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TransactionalEventProcessingService {

    private final EventProcessor processor;
    private final EventWorkRepository workRepository;

    public TransactionalEventProcessingService(EventProcessor processor, EventWorkRepository workRepository) {
        this.processor = processor;
        this.workRepository = workRepository;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void processAndComplete(ClaimedEvent event) {
        processor.process(event);
        if (!workRepository.markCompleted(event.id(), event.attemptNumber())) {
            throw new StaleClaimException();
        }
    }
}
