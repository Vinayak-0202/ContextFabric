package com.contextfabric.connector.sync;

import java.util.List;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.IngestionService;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SyncPageWriter {

    private final IngestionService ingestion;
    private final CheckpointRepository checkpoints;

    public SyncPageWriter(IngestionService ingestion, CheckpointRepository checkpoints) {
        this.ingestion = ingestion;
        this.checkpoints = checkpoints;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public SyncResult persistPage(ConnectorCheckpoint checkpoint, List<IngestEventRequest> events,
                                  String nextCursor, boolean hasMore) {
        int inserted = 0;
        for (IngestEventRequest event : events) {
            if (ingestion.ingest(checkpoint.tenantId(), checkpoint.sourceId(), event).created()) {
                inserted++;
            }
        }

        // Losing the revision race must roll back every new receipt on this page.
        if (!checkpoints.advanceCheckpoint(checkpoint, nextCursor)) {
            throw new StaleCheckpointException();
        }

        return new SyncResult(checkpoint.streamName(), events.size(), inserted, events.size() - inserted,
                hasMore, checkpoint.revision() + 1);
    }
}
