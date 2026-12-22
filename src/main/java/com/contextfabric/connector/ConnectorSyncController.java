package com.contextfabric.connector;

import java.util.List;
import java.util.UUID;

import com.contextfabric.connector.connection.SourceConnectionService;
import com.contextfabric.connector.ratelimit.ProviderRateLimitException;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.connector.sync.SyncResult;
import com.contextfabric.ingestion.EventConflictException;
import com.contextfabric.source.SourceNotFoundException;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}")
public class ConnectorSyncController {

    private final ConnectorSyncService service;
    private final SourceConnectionService connections;

    public ConnectorSyncController(ConnectorSyncService service, SourceConnectionService connections) {
        this.service = service;
        this.connections = connections;
    }

    public record ConnectionResponse(UUID sourceId, String providerCode, String providerAccountId,
                                     List<String> supportedStreams) {}

    @GetMapping("/connection")
    public ConnectionResponse connection(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                         @PathVariable UUID sourceId) {
        var connection = connections.resolve(tenantId, sourceId);
        var context = connection.context();
        return new ConnectionResponse(sourceId, context.providerCode(), context.providerAccountId(),
                connection.supportedStreams());
    }

    public record StreamsResponse(List<String> supportedStreams) {}

    @GetMapping("/sync/streams")
    public StreamsResponse streams(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                   @PathVariable UUID sourceId) {
        return new StreamsResponse(connections.resolve(tenantId, sourceId).supportedStreams());
    }

    @PostMapping("/sync/{streamName}")
    public SyncResult synchronize(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                  @PathVariable UUID sourceId, @PathVariable String streamName) {
        return service.synchronize(tenantId, sourceId, streamName);
    }

    @ExceptionHandler(ProviderRateLimitException.class)
    public ResponseEntity<ProblemDetail> rateLimited(ProviderRateLimitException failure) {
        long seconds = failure.decision().retryAfterSeconds();
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.TOO_MANY_REQUESTS, failure.getMessage());
        problem.setTitle("Provider rate limit exceeded");
        problem.setProperty("errorCode", "ACCOUNT_RATE_LIMITED");
        problem.setProperty("retryAfterSeconds", seconds);
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, Long.toString(seconds)).body(problem);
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
