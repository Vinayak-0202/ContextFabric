package com.contextfabric.reconciliation;

import java.util.LinkedHashMap;
import java.util.UUID;

import com.contextfabric.connector.ConnectorSyncService;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.crm.CustomerChangesStreamHandler;
import com.contextfabric.connector.provider.ProviderAccountDirectory;
import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import com.contextfabric.ingestion.IngestEventRequest;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ReconciliationService {

    private final ConnectorSyncService sync;
    private final ConnectorStreamRegistry streams;
    private final CheckpointRepository checkpoints;
    private final ReconciliationReader reader;

    public ReconciliationService(ConnectorSyncService sync, ConnectorStreamRegistry streams,
                                 CheckpointRepository checkpoints, ReconciliationReader reader) {
        this.sync = sync;
        this.streams = streams;
        this.checkpoints = checkpoints;
        this.reader = reader;
    }

    @Transactional(propagation = Propagation.NEVER)
    public ReconciliationReport preview(String tenantId, UUID sourceId, String streamName) {
        var connection = sync.requireStream(tenantId, sourceId, streamName);
        if (!ProviderAccountDirectory.PROVIDER.equals(connection.providerCode())
                || !CustomerChangesStreamHandler.STREAM_NAME.equals(streamName)) {
            throw new ConnectorAccessException(HttpStatus.BAD_REQUEST, "UNSUPPORTED_STREAM",
                    "Reconciliation is unavailable for this stream");
        }
        var captured = checkpoints.findCheckpoint(tenantId, sourceId, streamName)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "Synchronize this stream before requesting a reconciliation preview"));

        // The live cursor is only a comparison boundary. Always replay the first page.
        var handler = streams.resolve(connection.providerCode(), streamName);
        var page = handler.fetch(connection, null);
        var history = new LinkedHashMap<String, IngestEventRequest>();
        for (var event : page.events()) {
            if (history.putIfAbsent(event.externalEventId(), event) != null) {
                throw CrmException.invalidPage();
            }
        }
        return reader.compare(captured, page.nextCursor(), history);
    }
}
