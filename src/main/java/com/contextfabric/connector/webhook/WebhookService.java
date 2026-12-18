package com.contextfabric.connector.webhook;

import java.util.UUID;

import com.contextfabric.ingestion.IngestionResult;
import com.contextfabric.ingestion.IngestionService;
import com.contextfabric.source.SourceService;
import com.contextfabric.source.SourceStatus;
import com.contextfabric.source.SourceType;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class WebhookService {

    private final SourceService sources;
    private final WebhookSecretProvider secrets;
    private final WebhookSignatureVerifier verifier;
    private final WebhookEventAdapter adapter;
    private final IngestionService ingestion;

    public WebhookService(SourceService sources, WebhookSecretProvider secrets, WebhookSignatureVerifier verifier,
                          WebhookEventAdapter adapter, IngestionService ingestion) {
        this.sources = sources;
        this.secrets = secrets;
        this.verifier = verifier;
        this.adapter = adapter;
        this.ingestion = ingestion;
    }

    public IngestionResult receive(String tenantId, UUID sourceId, String timestamp, String signature, byte[] rawBody) {
        var source = sources.get(tenantId, sourceId);
        if (source.type() != SourceType.WEBHOOK || source.status() != SourceStatus.REGISTERED) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Delivery requires a registered WEBHOOK source");
        }
        verifier.verify(secrets.forSource(sourceId), timestamp, signature, rawBody);
        return ingestion.ingest(tenantId, sourceId, adapter.adapt(rawBody));
    }
}
