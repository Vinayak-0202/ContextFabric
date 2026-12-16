package com.contextfabric.identity;

import java.util.Optional;
import java.util.UUID;

public interface IdentityRepository {

    Optional<CustomerIdentityMapping> findMapping(String tenantId, UUID sourceCustomerId);

    CanonicalCustomer createCanonicalCustomer(String tenantId, UUID canonicalCustomerId);

    Optional<CanonicalCustomer> findCanonicalCustomer(String tenantId, UUID canonicalCustomerId);

    CustomerIdentityMapping insertMapping(String tenantId, UUID sourceCustomerId, UUID canonicalCustomerId,
                                          String evidenceRef);

    Optional<CustomerContextResponse> findContext(String tenantId, UUID canonicalCustomerId);
}
