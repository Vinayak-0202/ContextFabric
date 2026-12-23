package com.contextfabric.reconciliation;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;

import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.ingestion.EventContentComparator;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.RawEvent;
import org.springframework.stereotype.Component;

@Component
public class ReconciliationComparator {

    private final EventContentComparator content;

    public ReconciliationComparator(EventContentComparator content) {
        this.content = content;
    }

    ReconciliationReport compare(ConnectorCheckpoint captured, Collection<IngestEventRequest> history,
                                 List<RawEvent> existing) {
        var byId = HashMap.<String, RawEvent>newHashMap(existing.size());
        for (var receipt : existing) {
            byId.put(receipt.externalEventId(), receipt);
        }

        var discrepancies = new ArrayList<Discrepancy>();
        int missing = 0;
        int conflicts = 0;
        for (var event : history) {
            String id = event.externalEventId();
            var receipt = byId.get(id);
            if (receipt == null) {
                discrepancies.add(new Discrepancy(id, DiscrepancyType.MISSING));
                missing++;
            } else if (!content.equivalent(receipt, event)) {
                discrepancies.add(new Discrepancy(id, DiscrepancyType.CONFLICT));
                conflicts++;
            }
        }
        return new ReconciliationReport(captured.streamName(), ReconciliationStatus.COMPLETED, "PREVIEW",
                captured.revision(), history.size(), history.size() - discrepancies.size(), missing, conflicts,
                discrepancies);
    }
}
