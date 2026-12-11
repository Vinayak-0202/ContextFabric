package com.contextfabric.source;

import java.util.List;
import java.util.Optional;
import java.util.UUID;


public interface SourceRepository {

    Source save(Source source);

    Optional<Source> findByTenantIdAndId(
            String tenantId,
            UUID sourceId
    );

    List<Source> findAllByTenantId(
            String tenantId
    );
}
