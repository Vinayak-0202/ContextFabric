package com.contextfabric.reconciliation;

import java.util.UUID;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/sync/{streamName}/reconciliation")
public class ReconciliationController {

    private final ReconciliationService service;

    public ReconciliationController(ReconciliationService service) {
        this.service = service;
    }

    @PostMapping("/preview")
    public ReconciliationReport preview(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                        @PathVariable UUID sourceId, @PathVariable String streamName) {
        return service.preview(tenantId, sourceId, streamName);
    }
}
