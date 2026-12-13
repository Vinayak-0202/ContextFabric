package com.contextfabric.ingestion;

import java.net.URI;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/api/v1/tenants/{tenantId}/sources/{sourceId}/events")
public class IngestionController {

    private final IngestionService service;

    public IngestionController(IngestionService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<EventReceipt> ingest(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID sourceId,
            @Valid @RequestBody IngestEventRequest request
    ) {
        IngestionResult result = service.ingest(tenantId, sourceId, request);
        if (!result.created()) {
            return ResponseEntity.ok(result.receipt());
        }

        URI location = ServletUriComponentsBuilder.fromCurrentRequestUri()
                .pathSegment(result.receipt().id().toString()).build(true).toUri();
        return ResponseEntity.created(location).body(result.receipt());
    }

    @GetMapping("/{eventId}")
    public EventReceipt get(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID sourceId,
            @PathVariable UUID eventId
    ) {
        return service.get(tenantId, sourceId, eventId);
    }
}
