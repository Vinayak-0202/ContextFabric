package com.contextfabric.context;

import java.util.UUID;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/canonical-customers/{canonicalId}/context")
public class ContextController {

    private final ContextQueryService service;

    public ContextController(ContextQueryService service) {
        this.service = service;
    }

    @GetMapping
    public UnifiedCustomerContextResponse getContext(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID canonicalId
    ) {
        return service.getContext(tenantId, canonicalId);
    }
}
