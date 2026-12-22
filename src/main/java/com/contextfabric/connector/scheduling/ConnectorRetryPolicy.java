package com.contextfabric.connector.scheduling;

import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.ingestion.EventConflictException;
import org.springframework.stereotype.Component;

@Component
public class ConnectorRetryPolicy {

    public record Decision(String errorCode, int delaySeconds, boolean countFailure, boolean pause) {
    }

    public Decision decide(RuntimeException failure, int previousFailures) {
        if (failure instanceof ConnectorAccessException access) {
            return new Decision(access.errorCode(), 0, true, true);
        }
        if (failure instanceof StaleCheckpointException) {
            return new Decision("STALE_CHECKPOINT", 1, false, false);
        }
        if (failure instanceof EventConflictException) {
            return new Decision("EVENT_CONFLICT", 0, true, true);
        }
        if (failure instanceof CrmException crm) {
            int delay = Math.min(60, 5 << Math.min(previousFailures, 4));
            return switch (crm.getStatusCode().value()) {
                case 503 -> new Decision("CRM_UNAVAILABLE", delay, true, false);
                case 504 -> new Decision("CRM_TIMEOUT", delay, true, false);
                default -> new Decision("CRM_ERROR", delay, true, false);
            };
        }
        throw failure;
    }

}
