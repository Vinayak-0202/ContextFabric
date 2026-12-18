package com.contextfabric.connector.webhook;

import java.io.IOException;
import java.net.URI;
import java.util.UUID;

import com.contextfabric.ingestion.EventReceipt;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
public class WebhookController {

    private static final int MAX_BODY_BYTES = 256 * 1024;

    private final WebhookService service;

    public WebhookController(WebhookService service) {
        this.service = service;
    }

    @PostMapping(path = "/api/v1/tenants/{tenantId}/sources/{sourceId}/webhooks",
            consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<EventReceipt> receive(
            @PathVariable @NotBlank @Size(max = 64) String tenantId,
            @PathVariable UUID sourceId,
            HttpServletRequest request
    ) throws IOException {
        // Read one extra byte to detect oversize deliveries even without Content-Length.
        byte[] rawBody = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        if (rawBody.length > MAX_BODY_BYTES) {
            throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE, "Webhook body exceeds 256 KiB");
        }

        var result = service.receive(tenantId, sourceId, singleHeader(request, "X-Webhook-Timestamp"),
                singleHeader(request, "X-Webhook-Signature"), rawBody);
        if (!result.created()) {
            return ResponseEntity.ok(result.receipt());
        }
        URI location = ServletUriComponentsBuilder.fromCurrentContextPath()
                .pathSegment("api", "v1", "tenants", tenantId, "sources", sourceId.toString(),
                        "events", result.receipt().id().toString())
                .build().encode().toUri();
        return ResponseEntity.created(location).body(result.receipt());
    }

    private static String singleHeader(HttpServletRequest request, String name) {
        var values = request.getHeaders(name);
        if (!values.hasMoreElements()) {
            return null;
        }
        String value = values.nextElement();
        return values.hasMoreElements() ? null : value;
    }
}
