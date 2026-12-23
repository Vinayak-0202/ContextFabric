package com.contextfabric.reconciliation;

import java.util.Map;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.RawEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReconciliationReader {

    private final CheckpointRepository checkpoints;
    private final RawEventRepository receipts;
    private final ReconciliationComparator comparator;

    public ReconciliationReader(CheckpointRepository checkpoints, RawEventRepository receipts,
                                ReconciliationComparator comparator) {
        this.checkpoints = checkpoints;
        this.receipts = receipts;
        this.comparator = comparator;
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public ReconciliationReport compare(ConnectorCheckpoint captured, String nextCursor,
                                        Map<String, IngestEventRequest> history) {
        // This first read establishes the snapshot shared with the batch lookup.
        var current = checkpoints.findCheckpoint(captured.tenantId(), captured.sourceId(), captured.streamName());
        if (current.isEmpty() || !current.get().equals(captured)) {
            return ReconciliationReport.skipped(captured, ReconciliationStatus.STALE_PREVIEW);
        }
        if (!nextCursor.equals(captured.cursorValue())) {
            return ReconciliationReport.skipped(captured, ReconciliationStatus.INCONCLUSIVE);
        }

        var existing = receipts.findByExternalIdentities(captured.tenantId(), captured.sourceId(), history.keySet());
        return comparator.compare(captured, history.values(), existing);
    }
}
