package com.contextfabric.identity;

import java.util.Optional;
import java.util.UUID;

import com.contextfabric.customer.CustomerNotFoundException;
import com.contextfabric.customer.CustomerRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IdentityService {

    private final CustomerRepository customers;
    private final IdentityRepository identities;

    public IdentityService(CustomerRepository customers, IdentityRepository identities) {
        this.customers = customers;
        this.identities = identities;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public CreateResult create(String tenantId, CreateCanonicalCustomerRequest request) {
        UUID sourceCustomerId = request.sourceCustomerId();
        lockSourceCustomer(tenantId, sourceCustomerId);

        Optional<CustomerIdentityMapping> existing = identities.findMapping(tenantId, sourceCustomerId);
        if (existing.isPresent()) {
            return new CreateResult(requireCanonicalCustomer(tenantId, existing.get().canonicalCustomerId()), false);
        }

        CanonicalCustomer canonical = identities.createCanonicalCustomer(tenantId, UUID.randomUUID());
        identities.insertMapping(tenantId, sourceCustomerId, canonical.id(), request.evidenceRef());
        return new CreateResult(canonical, true);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public LinkResult link(String tenantId, UUID canonicalId, UUID sourceCustomerId, LinkIdentityRequest request) {
        lockSourceCustomer(tenantId, sourceCustomerId);
        requireCanonicalCustomer(tenantId, canonicalId);

        Optional<CustomerIdentityMapping> existing = identities.findMapping(tenantId, sourceCustomerId);
        if (existing.isPresent()) {
            CustomerIdentityMapping mapping = existing.get();
            if (!canonicalId.equals(mapping.canonicalCustomerId())) {
                throw new IdentityConflictException();
            }
            return new LinkResult(mapping, false);
        }

        CustomerIdentityMapping mapping = identities.insertMapping(tenantId, sourceCustomerId, canonicalId,
                request.evidenceRef());
        return new LinkResult(mapping, true);
    }

    public CustomerContextResponse getContext(String tenantId, UUID canonicalId) {
        return identities.findContext(tenantId, canonicalId).orElseThrow(CanonicalCustomerNotFoundException::new);
    }

    private void lockSourceCustomer(String tenantId, UUID sourceCustomerId) {
        if (!customers.lockByTenantAndId(tenantId, sourceCustomerId)) {
            throw new CustomerNotFoundException();
        }
    }

    private CanonicalCustomer requireCanonicalCustomer(String tenantId, UUID canonicalId) {
        return identities.findCanonicalCustomer(tenantId, canonicalId).orElseThrow(CanonicalCustomerNotFoundException::new);
    }

    public record CreateResult(CanonicalCustomer customer, boolean created) {}

    public record LinkResult(CustomerIdentityMapping mapping, boolean created) {}
}
