package com.contextfabric.reconciliation;

import java.util.UUID;

import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.ingestion.EventConflictException;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/sync/{streamName}/reconciliation")
public class ReconciliationController {

    private final ReconciliationService service;
    private final int pageSize;

    public ReconciliationController(ReconciliationService service, @Value("${contextfabric.crm.page-size}") int pageSize) {
        this.service = service;
        this.pageSize = pageSize;
    }

    @PostMapping("/preview")
    public ReconciliationReport preview(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                        @PathVariable UUID sourceId, @PathVariable String streamName) {
        return service.preview(tenantId, sourceId, streamName);
    }

    @PostMapping("/repair")
    public ReconciliationRepairResponse repair(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                                @PathVariable UUID sourceId, @PathVariable String streamName,
                                                @RequestBody JsonNode body) {
        return service.repair(tenantId, sourceId, streamName, ReconciliationRepairRequest.parse(body, pageSize));
    }

    @ExceptionHandler({StaleCheckpointException.class, EventConflictException.class})
    public ProblemDetail conflict(RuntimeException failure) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, failure.getMessage());
    }
}
