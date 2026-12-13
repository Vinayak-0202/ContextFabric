package com.contextfabric.tenant;

import java.util.Optional;

public interface TenantRepository {

	void insert(Tenant tenant);

	Optional<Tenant> findById(String id);
}
