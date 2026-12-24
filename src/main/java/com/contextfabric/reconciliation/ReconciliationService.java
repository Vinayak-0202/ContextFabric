package com.contextfabric.reconciliation;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import com.contextfabric.connector.ConnectorSyncService;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.crm.CustomerChangesStreamHandler;
import com.contextfabric.connector.provider.ProviderAccountDirectory;
import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.ingestion.IngestEventRequest;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
@Transactional(propagation = Propagation.NEVER)
public class ReconciliationService {

    private record HistoricalPage(ConnectorCheckpoint captured, String nextCursor,
                                  Map<String, IngestEventRequest> events) {}

    private final ConnectorSyncService sync;
    private final ConnectorStreamRegistry streams;
    private final CheckpointRepository checkpoints;
    private final ReconciliationReader reader;
    private final ReconciliationRepairWriter writer;

    public ReconciliationService(ConnectorSyncService sync, ConnectorStreamRegistry streams,
                                 CheckpointRepository checkpoints, ReconciliationReader reader,
                                 ReconciliationRepairWriter writer) {
        this.sync = sync;
        this.streams = streams;
        this.checkpoints = checkpoints;
        this.reader = reader;
        this.writer = writer;
    }

    public ReconciliationReport preview(String tenantId, UUID sourceId, String streamName) {
        var page = fetchHistory(tenantId, sourceId, streamName, null);
        return reader.compare(page.captured(), page.nextCursor(), page.events());
    }

    public ReconciliationRepairResponse repair(String tenantId, UUID sourceId, String streamName,
                                                ReconciliationRepairRequest request) {
        var page = fetchHistory(tenantId, sourceId, streamName, request.expectedCheckpointRevision());
        if (!page.nextCursor().equals(page.captured().cursorValue())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Historical page does not end at the live checkpoint");
        }
        if (!page.events().keySet().containsAll(request.externalEventIds())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "A requested event is absent from the historical page");
        }
        var selected = request.externalEventIds().stream().map(page.events()::get).toList();
        return writer.repair(page.captured(), selected);
    }

    private HistoricalPage fetchHistory(String tenantId, UUID sourceId, String streamName, Long expectedRevision) {
        var connection = sync.requireStream(tenantId, sourceId, streamName);
        if (!ProviderAccountDirectory.PROVIDER.equals(connection.providerCode())
                || !CustomerChangesStreamHandler.STREAM_NAME.equals(streamName)) {
            throw new ConnectorAccessException(HttpStatus.BAD_REQUEST, "UNSUPPORTED_STREAM",
                    "Reconciliation is unavailable for this stream");
        }
        var captured = checkpoints.findCheckpoint(tenantId, sourceId, streamName)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "Synchronize this stream before reconciliation"));
        if (expectedRevision != null && (captured.cursorValue() == null || captured.revision() != expectedRevision)) {
            throw new StaleCheckpointException();
        }

        // The live cursor is only a comparison boundary. Always replay the first page.
        var handler = streams.resolve(connection.providerCode(), streamName);
        var page = handler.fetch(connection, null);
        var history = new LinkedHashMap<String, IngestEventRequest>();
        for (var event : page.events()) {
            if (history.putIfAbsent(event.externalEventId(), event) != null) {
                throw CrmException.invalidPage();
            }
        }
        return new HistoricalPage(captured, page.nextCursor(), history);
    }
}
