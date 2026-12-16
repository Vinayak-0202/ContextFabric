package com.contextfabric.customer;

import java.util.UUID;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/customers")
public class CustomerController {

    private final CustomerQueryService queryService;

    public CustomerController(CustomerQueryService queryService) {
        this.queryService = queryService;
    }

    @GetMapping("/{customerId}")
    public Customer get(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID sourceId,
            @PathVariable UUID customerId
    ) {
        return queryService.get(tenantId, sourceId, customerId);
    }
}
