package com.contextfabric.identity;

import java.net.URI;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/canonical-customers")
public class IdentityController {

    private final IdentityService service;

    public IdentityController(IdentityService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<CanonicalCustomer> create(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @Valid @RequestBody CreateCanonicalCustomerRequest request
    ) {
        IdentityService.CreateResult result = service.create(tenantId, request);
        if (!result.created()) {
            return ResponseEntity.ok(result.customer());
        }

        URI location = ServletUriComponentsBuilder.fromCurrentRequestUri()
                .pathSegment(result.customer().id().toString()).build(true).toUri();
        return ResponseEntity.created(location).body(result.customer());
    }

    @PutMapping("/{canonicalId}/identities/{sourceCustomerId}")
    public ResponseEntity<CustomerIdentityMapping> link(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID canonicalId,
            @PathVariable UUID sourceCustomerId,
            @Valid @RequestBody LinkIdentityRequest request
    ) {
        IdentityService.LinkResult result = service.link(tenantId, canonicalId, sourceCustomerId, request);
        if (!result.created()) {
            return ResponseEntity.ok(result.mapping());
        }

        URI location = ServletUriComponentsBuilder.fromCurrentRequestUri().build(true).toUri();
        return ResponseEntity.created(location).body(result.mapping());
    }

    @GetMapping("/{canonicalId}")
    public CustomerContextResponse getContext(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID canonicalId
    ) {
        return service.getContext(tenantId, canonicalId);
    }
}
