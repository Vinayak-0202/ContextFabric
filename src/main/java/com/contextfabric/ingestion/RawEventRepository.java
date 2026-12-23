package com.contextfabric.ingestion;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface RawEventRepository {

    Optional<EventReceipt> insertIfAbsent(RawEvent event);

    Optional<RawEvent> findByExternalIdentity(String tenantId, UUID sourceId, String externalEventId);

    List<RawEvent> findByExternalIdentities(String tenantId, UUID sourceId, Collection<String> externalEventIds);

    Optional<EventReceipt> findById(String tenantId, UUID sourceId, UUID eventId);
}
