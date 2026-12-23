package com.contextfabric.ingestion;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import com.contextfabric.source.SourceService;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IngestionService {

    private final SourceService sourceService;
    private final RawEventRepository repository;
    private final EventContentComparator content;

    public IngestionService(SourceService sourceService, RawEventRepository repository, EventContentComparator content) {
        this.sourceService = sourceService;
        this.repository = repository;
        this.content = content;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public IngestionResult ingest(String tenantId, UUID sourceId, IngestEventRequest request) {
        sourceService.get(tenantId, sourceId);

        RawEvent event = new RawEvent(UUID.randomUUID(), tenantId, sourceId, request.externalEventId(),
                request.eventType(), request.payload(), EventStatus.RECEIVED, Instant.now());
        Optional<EventReceipt> inserted = repository.insertIfAbsent(event);
        if (inserted.isPresent()) {
            return new IngestionResult(inserted.get(), true);
        }

        // A separate statement sees the winning row after a concurrent insert commits.
        RawEvent existing = repository.findByExternalIdentity(tenantId, sourceId, event.externalEventId())
                .orElseThrow(() -> new IllegalStateException("Conflicting raw event was not found"));
        if (!content.equivalent(existing, request)) {
            throw new EventConflictException();
        }
        return new IngestionResult(existing.receipt(), false);
    }

    public EventReceipt get(String tenantId, UUID sourceId, UUID eventId) {
        sourceService.get(tenantId, sourceId);
        return repository.findById(tenantId, sourceId, eventId).orElseThrow(EventNotFoundException::new);
    }
}
