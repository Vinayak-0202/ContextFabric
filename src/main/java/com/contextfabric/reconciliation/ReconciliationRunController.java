package com.contextfabric.reconciliation;

import java.util.UUID;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/sync/{streamName}/reconciliation/runs")
public class ReconciliationRunController {

    private final ReconciliationRunService service;

    public ReconciliationRunController(ReconciliationRunService service) {
        this.service = service;
    }

    // Some clients send a form content type even on a zero-byte POST. There is no body to decode.
    @PostMapping(headers = "Content-Length=0")
    @ResponseStatus(HttpStatus.CREATED)
    public ReconciliationRunResponse startEmpty(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                                @PathVariable UUID sourceId, @PathVariable String streamName) {
        return service.start(tenantId, sourceId, streamName, ReconciliationExecutionMode.MANUAL);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ReconciliationRunResponse start(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                           @PathVariable UUID sourceId, @PathVariable String streamName,
                                           @RequestBody(required = false) JsonNode body) {
        var mode = ReconciliationExecutionMode.MANUAL;
        if (body != null && !(body.isObject() && body.isEmpty())) {
            var value = body.path("executionMode");
            if (body.size() != 1 || !value.isString()
                    || !("MANUAL".equals(value.stringValue()) || "AUTOMATIC".equals(value.stringValue()))) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected executionMode MANUAL or AUTOMATIC");
            }
            mode = ReconciliationExecutionMode.valueOf(value.stringValue());
        }
        return service.start(tenantId, sourceId, streamName, mode);
    }

    @PostMapping("/{runId}/step")
    public ReconciliationRunResponse step(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                          @PathVariable UUID sourceId, @PathVariable String streamName,
                                          @PathVariable UUID runId, @RequestBody JsonNode body) {
        var revision = body.path("expectedRunRevision");
        if (body.size() != 1 || !revision.isIntegralNumber() || !revision.canConvertToLong() || revision.longValue() < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Supply only a nonnegative integer expectedRunRevision");
        }
        return service.step(tenantId, sourceId, streamName, runId, revision.longValue());
    }

    @GetMapping("/{runId}")
    public ReconciliationRunResponse progress(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                              @PathVariable UUID sourceId, @PathVariable String streamName,
                                              @PathVariable UUID runId) {
        return service.progress(tenantId, sourceId, streamName, runId);
    }

    @GetMapping("/{runId}/discrepancies")
    public ReconciliationDiscrepancies discrepancies(@PathVariable @NotBlank @Size(max = 64) String tenantId,
                                                     @PathVariable UUID sourceId, @PathVariable String streamName,
                                                     @PathVariable UUID runId,
                                                     @RequestParam(defaultValue = "50") @Min(1) @Max(100) int limit,
                                                     @RequestParam(defaultValue = "") @Size(max = 200) String after) {
        if (after.indexOf(0) >= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid event ID");
        }
        return service.discrepancies(tenantId, sourceId, streamName, runId, after, limit);
    }
}
