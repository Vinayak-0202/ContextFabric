package com.contextfabric.source;

import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import com.contextfabric.connector.connection.SourceConnectionService;
import com.contextfabric.tenant.TenantService;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SourceService {

	private final SourceRepository repository;
	private final TenantService tenantService;
	private final SourceConnectionService connections;

	public SourceService(SourceRepository repository, TenantService tenantService, SourceConnectionService connections) {
		this.repository = repository;
		this.tenantService = tenantService;
		this.connections = connections;
	}

	@Transactional
	public SourceResponse register(String tenantId, RegisterSourceRequest request) {
		Source source = new Source(UUID.randomUUID(), tenantId, request.name(), request.type(),
				SourceStatus.REGISTERED);
		if (request.connection() == null) {
			return toResponse(repository.save(source));
		}
		tenantService.requireExistingTenant(tenantId);
		var binding = connections.approve(source, request.connection());
		repository.save(source);
		connections.bind(binding);
		return toResponse(source);
	}

	public SourceResponse get(String tenantId, UUID sourceId) {
		return repository.findByTenantIdAndId(tenantId, sourceId)
				.map(SourceService::toResponse)
				.orElseThrow(SourceNotFoundException::new);
	}

	public List<SourceResponse> list(String tenantId) {
		tenantService.requireExistingTenant(tenantId);
		return repository.findAllByTenantId(tenantId).stream()
				.sorted(Comparator.comparing(Source::id))
				.map(SourceService::toResponse)
				.toList();
	}

	private static SourceResponse toResponse(Source source) {
		return new SourceResponse(source.id(), source.tenantId(), source.name(), source.type(), source.status());
	}
}
