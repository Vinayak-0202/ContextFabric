package com.contextfabric.source;

import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import org.springframework.stereotype.Service;

@Service
public class SourceService {

	private final SourceRepository repository;

	public SourceService(SourceRepository repository) {
		this.repository = repository;
	}

	public SourceResponse register(String tenantId, RegisterSourceRequest request) {
		Source source = new Source(UUID.randomUUID(), tenantId, request.name(), request.type(),
				SourceStatus.REGISTERED);
		return toResponse(repository.save(source));
	}

	public SourceResponse get(String tenantId, UUID sourceId) {
		return repository.findByTenantIdAndId(tenantId, sourceId)
				.map(SourceService::toResponse)
				.orElseThrow(SourceNotFoundException::new);
	}

	public List<SourceResponse> list(String tenantId) {
		return repository.findAllByTenantId(tenantId).stream()
				.sorted(Comparator.comparing(Source::id))
				.map(SourceService::toResponse)
				.toList();
	}

	private static SourceResponse toResponse(Source source) {
		return new SourceResponse(source.id(), source.tenantId(), source.name(), source.type(), source.status());
	}
}
