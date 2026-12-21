package com.contextfabric.connector.scheduling;

import java.util.UUID;

import com.contextfabric.connector.ConnectorSyncService;
import com.contextfabric.source.SourceNotFoundException;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/sync/{streamName}/schedule")
public class ConnectorScheduleController {

    private final ConnectorSyncService sync;
    private final ConnectorSyncJobRepository jobs;

    public ConnectorScheduleController(ConnectorSyncService sync, ConnectorSyncJobRepository jobs) {
        this.sync = sync;
        this.jobs = jobs;
    }

    @PutMapping
    public ConnectorSyncJob configure(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                      @PathVariable UUID sourceId, @PathVariable String streamName,
                                      @RequestBody JsonNode request) {
        sync.requireStream(tenantId, sourceId, streamName);
        JsonNode enabled = request.path("enabled");
        JsonNode interval = request.path("intervalSeconds");
        if (!enabled.isBoolean() || !interval.isIntegralNumber() || !interval.canConvertToInt()
                || interval.intValue() < 5 || interval.intValue() > 3600) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Supply a boolean enabled and an integer intervalSeconds from 5 through 3600");
        }
        return jobs.configure(tenantId, sourceId, streamName,
                enabled.booleanValue(), interval.intValue());
    }

    @GetMapping
    public ConnectorSyncJob get(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                @PathVariable UUID sourceId, @PathVariable String streamName) {
        sync.requireStream(tenantId, sourceId, streamName);
        return jobs.find(tenantId, sourceId, streamName)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Schedule not configured"));
    }

    @ExceptionHandler(SourceNotFoundException.class)
    public ProblemDetail sourceNotFound(SourceNotFoundException failure) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, failure.getMessage());
    }
}
