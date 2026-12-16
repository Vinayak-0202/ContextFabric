package com.contextfabric.order;

import com.contextfabric.processing.InvalidBusinessEventException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.node.ObjectNode;

import static com.contextfabric.processing.SnapshotFields.requiredEnum;
import static com.contextfabric.processing.SnapshotFields.requiredLong;
import static com.contextfabric.processing.SnapshotFields.requiredString;
import static com.contextfabric.processing.SnapshotFields.requiredVersion;

@Component
public class OrderNormalizer {

    public OrderSnapshot normalize(ObjectNode payload) {
        String orderId = requiredString(payload, "orderId", 200);
        String customerId = requiredString(payload, "customerId", 200);
        long amountMinor = requiredLong(payload, "amountMinor");
        if (amountMinor < 0) {
            throw new InvalidBusinessEventException("amountMinor must be nonnegative");
        }
        String currency = requiredString(payload, "currency", 3);
        if (!"INR".equals(currency) && !"USD".equals(currency)) {
            throw new InvalidBusinessEventException("currency must be INR or USD");
        }
        OrderStatus status = requiredEnum(payload, "status", 30, OrderStatus.class);
        return new OrderSnapshot(orderId, customerId, amountMinor, currency, status, requiredVersion(payload));
    }
}
