package com.contextfabric.connector;

import java.util.UUID;

import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.connector.sync.SyncResult;
import com.contextfabric.ingestion.EventConflictException;
import com.contextfabric.source.SourceNotFoundException;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ConnectorSyncController {

    private final ConnectorSyncService service;

    public ConnectorSyncController(ConnectorSyncService service) {
        this.service = service;
    }

    @PostMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/sync/customer-changes")
    public SyncResult synchronize(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                  @PathVariable UUID sourceId) {
        return service.synchronize(tenantId, sourceId);
    }

    @ExceptionHandler(SourceNotFoundException.class)
    public ProblemDetail sourceNotFound(SourceNotFoundException failure) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, failure.getMessage());
    }

    @ExceptionHandler({StaleCheckpointException.class, EventConflictException.class})
    public ProblemDetail conflict(RuntimeException failure) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, failure.getMessage());
    }
}
