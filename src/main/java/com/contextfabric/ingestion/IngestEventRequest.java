package com.contextfabric.ingestion;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.annotation.JsonDeserialize;
import tools.jackson.databind.node.ObjectNode;

public record IngestEventRequest(
        @NotBlank @Size(max = 200)
        @JsonDeserialize(using = IngestEventRequest.StrictStringDeserializer.class)
        String externalEventId,
        @NotBlank @Size(max = 100)
        @JsonDeserialize(using = IngestEventRequest.StrictStringDeserializer.class)
        String eventType,
        @NotNull ObjectNode payload
) {
    static class StrictStringDeserializer extends ValueDeserializer<String> {

        @Override
        public String deserialize(JsonParser parser, DeserializationContext context) {
            if (!parser.hasToken(JsonToken.VALUE_STRING)) {
                return (String) context.handleUnexpectedToken(String.class, parser);
            }
            return parser.getString();
        }
    }
}
