package com.contextfabric.tenant;

import java.util.UUID;

import org.springframework.stereotype.Service;

@Service
public class TenantService {

	private final TenantRepository repository;

	public TenantService(TenantRepository repository) {
		this.repository = repository;
	}

	public TenantResponse create(CreateTenantRequest request) {
		Tenant tenant = new Tenant(UUID.randomUUID().toString(), request.name());
		repository.insert(tenant);
		return toResponse(tenant);
	}

	public TenantResponse get(String tenantId) {
		return toResponse(findRequiredTenant(tenantId));
	}

	public void requireExistingTenant(String tenantId) {
		findRequiredTenant(tenantId);
	}

	private Tenant findRequiredTenant(String tenantId) {
		return repository.findById(tenantId).orElseThrow(TenantNotFoundException::new);
	}

	private static TenantResponse toResponse(Tenant tenant) {
		return new TenantResponse(tenant.id(), tenant.name());
	}
}
