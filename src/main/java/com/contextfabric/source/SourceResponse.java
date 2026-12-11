package com.contextfabric.source;

import java.util.UUID;

public record SourceResponse(UUID id, String tenantId, String name, SourceType type, SourceStatus status) {

}
