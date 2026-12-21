package com.contextfabric.connector.order;

import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.order.OrderNormalizer;
import com.contextfabric.processing.InvalidBusinessEventException;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OrderEventAdapter {

    private final JsonMapper json;
    private final Validator validator;
    private final OrderNormalizer normalizer;

    public OrderEventAdapter(JsonMapper json, Validator validator, OrderNormalizer normalizer) {
        this.json = json;
        this.validator = validator;
        this.normalizer = normalizer;
    }

    public IngestEventRequest adapt(OrderChange change) {
        var payload = json.createObjectNode()
                .put("orderId", change.orderId())
                .put("customerId", change.customerId())
                .put("amountMinor", change.amountMinor())
                .put("currency", change.currency())
                .put("status", change.status())
                .put("sourceVersion", change.sourceVersion());
        var request = new IngestEventRequest(change.changeId(), change.eventType(), payload);
        if (!validator.validate(request).isEmpty()
                || !("order.created".equals(change.eventType()) || "order.updated".equals(change.eventType()))) {
            throw CrmException.invalidPage();
        }
        try {
            normalizer.normalize(payload);
        } catch (InvalidBusinessEventException failure) {
            throw CrmException.invalidPage();
        }
        return request;
    }
}
