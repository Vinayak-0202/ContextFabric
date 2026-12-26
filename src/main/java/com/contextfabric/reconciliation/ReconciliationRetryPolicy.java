package com.contextfabric.reconciliation;

import java.time.Instant;

import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.ratelimit.ProviderRateLimitException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class ReconciliationRetryPolicy {

    record Decision(String code, int failures, int delaySeconds, Instant deadline, String reason) {}

    private final int maxFailures;

    ReconciliationRetryPolicy(@Value("${contextfabric.reconciliation.scheduling.max-failures}") int maxFailures) {
        if (maxFailures < 1) {
            throw new IllegalArgumentException("Reconciliation max-failures must be positive");
        }
        this.maxFailures = maxFailures;
    }

    Decision decide(RuntimeException failure, int previous) {
        int failures = previous + 1;
        String code;
        Instant deadline = null;
        if (failure instanceof ConnectorAccessException access) {
            return new Decision(access.errorCode(), failures, 0, null, access.errorCode());
        } else if (failure instanceof ProviderRateLimitException limit) {
            deadline = limit.decision().eligibleAt();
            if (!limit.providerRejected()) {
                return new Decision("ACCOUNT_RATE_LIMITED", previous, 1, deadline, null);
            }
            code = "CRM_RATE_LIMITED";
        } else if (failure instanceof CrmException crm) {
            code = switch (crm.getStatusCode().value()) {
                case 503 -> "CRM_UNAVAILABLE";
                case 504 -> "CRM_TIMEOUT";
                default -> "CRM_ERROR";
            };
        } else {
            throw failure;
        }
        int seconds = Math.min(60, 5 << Math.min(previous, 4));
        return new Decision(code, failures, seconds, deadline, failures >= maxFailures ? "RETRY_EXHAUSTED" : null);
    }
}
