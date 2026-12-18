package com.contextfabric.connector.webhook;

import com.contextfabric.ingestion.IngestEventRequest;
import jakarta.validation.Validator;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@Component
public class WebhookEventAdapter {

    private final ObjectReader reader;
    private final Validator validator;

    public WebhookEventAdapter(JsonMapper json, Validator validator) {
        this.reader = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
        this.validator = validator;
    }

    public IngestEventRequest adapt(byte[] rawBody) {
        JsonNode envelope;
        try {
            envelope = reader.readTree(rawBody);
        } catch (JacksonException failure) {
            throw invalidEnvelope();
        }
        if (envelope == null || !envelope.path("eventId").isString() || !envelope.path("type").isString()
                || !(envelope.path("data") instanceof ObjectNode data)) {
            throw invalidEnvelope();
        }

        var request = new IngestEventRequest(envelope.get("eventId").stringValue(),
                envelope.get("type").stringValue(), data);
        if (!validator.validate(request).isEmpty()) {
            throw invalidEnvelope();
        }
        return request;
    }

    private static ResponseStatusException invalidEnvelope() {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid webhook event envelope");
    }
}
