package com.contextfabric.connector.crm;

import com.contextfabric.customer.CustomerNormalizer;
import com.contextfabric.customer.InvalidCustomerEventException;
import com.contextfabric.ingestion.IngestEventRequest;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class CrmEventAdapter {

    private final JsonMapper json;
    private final Validator validator;
    private final CustomerNormalizer normalizer;

    public CrmEventAdapter(JsonMapper json, Validator validator, CustomerNormalizer normalizer) {
        this.json = json;
        this.validator = validator;
        this.normalizer = normalizer;
    }

    public IngestEventRequest adapt(CrmChange change) {
        var payload = json.createObjectNode()
                .put("customerId", change.customerId())
                .put("name", change.name())
                .put("email", change.email())
                .put("sourceVersion", change.sourceVersion());
        var request = new IngestEventRequest(change.changeId(), change.eventType(), payload);

        // Internal calls to IngestionService bypass MVC's @Valid check.
        if (!validator.validate(request).isEmpty()
                || !("customer.created".equals(change.eventType()) || "customer.updated".equals(change.eventType()))) {
            throw CrmException.invalidPage();
        }
        try {
            normalizer.normalize(payload);
        } catch (InvalidCustomerEventException failure) {
            throw CrmException.invalidPage();
        }
        return request;
    }
}
