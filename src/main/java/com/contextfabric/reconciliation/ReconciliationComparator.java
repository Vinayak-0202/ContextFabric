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

    record Observation(String externalEventId, ReconciliationEventOutcome outcome) {}

    record Comparison(List<Observation> events, int matched, int missing, int conflicts) {}

    private final EventContentComparator content;

    public ReconciliationComparator(EventContentComparator content) {
        this.content = content;
    }

    ReconciliationReport compare(ConnectorCheckpoint captured, Collection<IngestEventRequest> history,
                                 List<RawEvent> existing) {
        var comparison = classify(history, existing);
        var discrepancies = comparison.events().stream()
                .filter(event -> event.outcome() != ReconciliationEventOutcome.MATCHED)
                .map(event -> new Discrepancy(event.externalEventId(), DiscrepancyType.valueOf(event.outcome().name())))
                .toList();
        return new ReconciliationReport(captured.streamName(), ReconciliationStatus.COMPLETED, "PREVIEW",
                captured.revision(), history.size(), comparison.matched(), comparison.missing(),
                comparison.conflicts(), discrepancies);
    }

    Comparison classify(Collection<IngestEventRequest> history, List<RawEvent> existing) {
        var byId = HashMap.<String, RawEvent>newHashMap(existing.size());
        for (var receipt : existing) {
            byId.put(receipt.externalEventId(), receipt);
        }

        var events = new ArrayList<Observation>(history.size());
        int missing = 0;
        int conflicts = 0;
        for (var event : history) {
            String id = event.externalEventId();
            var receipt = byId.get(id);
            if (receipt == null) {
                events.add(new Observation(id, ReconciliationEventOutcome.MISSING));
                missing++;
            } else if (!content.equivalent(receipt, event)) {
                events.add(new Observation(id, ReconciliationEventOutcome.CONFLICT));
                conflicts++;
            } else {
                events.add(new Observation(id, ReconciliationEventOutcome.MATCHED));
            }
        }
        return new Comparison(events, events.size() - missing - conflicts, missing, conflicts);
    }
}
