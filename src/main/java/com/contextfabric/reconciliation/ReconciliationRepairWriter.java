package com.contextfabric.reconciliation;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.IngestionService;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReconciliationRepairWriter {

    private final IngestionService ingestion;
    private final CheckpointRepository checkpoints;
    private final ReconciliationRepairRepository audits;

    public ReconciliationRepairWriter(IngestionService ingestion, CheckpointRepository checkpoints,
                                      ReconciliationRepairRepository audits) {
        this.ingestion = ingestion;
        this.checkpoints = checkpoints;
        this.audits = audits;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public ReconciliationRepairResponse repair(ConnectorCheckpoint captured, List<IngestEventRequest> selected) {
        var results = new ArrayList<ReconciliationRepairResponse.Result>(selected.size());
        int inserted = 0;
        // Overlapping repairs must acquire receipt identities in the same order.
        var ordered = selected.stream().sorted(Comparator.comparing(IngestEventRequest::externalEventId)).toList();
        for (var event : ordered) {
            var result = ingestion.ingest(captured.tenantId(), captured.sourceId(), event);
            if (result.created()) {
                inserted++;
            }
            results.add(new ReconciliationRepairResponse.Result(event.externalEventId(),
                    result.created() ? RepairOutcome.REPAIRED : RepairOutcome.ALREADY_PRESENT));
        }

        // Match SyncPageWriter's receipt-before-checkpoint order. Hold the lock through audit and commit.
        checkpoints.lockCheckpoint(captured.tenantId(), captured.sourceId(), captured.streamName())
                .filter(captured::equals).orElseThrow(StaleCheckpointException::new);

        var response = new ReconciliationRepairResponse(UUID.randomUUID(), captured.streamName(),
                captured.revision(), selected.size(), inserted, selected.size() - inserted, results);
        audits.insert(captured.tenantId(), captured.sourceId(), response);
        return response;
    }
}
