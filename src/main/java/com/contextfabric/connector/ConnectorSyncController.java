package com.contextfabric.connector;

import java.util.List;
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
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/sync")
public class ConnectorSyncController {

    private final ConnectorSyncService service;

    public ConnectorSyncController(ConnectorSyncService service) {
        this.service = service;
    }

    public record StreamsResponse(List<String> supportedStreams) {}

    @GetMapping("/streams")
    public StreamsResponse streams(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                   @PathVariable UUID sourceId) {
        return new StreamsResponse(service.supportedStreams(tenantId, sourceId));
    }

    @PostMapping("/{streamName}")
    public SyncResult synchronize(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                  @PathVariable UUID sourceId, @PathVariable String streamName) {
        return service.synchronize(tenantId, sourceId, streamName);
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
