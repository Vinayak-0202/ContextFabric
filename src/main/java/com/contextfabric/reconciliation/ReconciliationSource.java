package com.contextfabric.reconciliation;

import java.util.UUID;

import com.contextfabric.connector.ConnectorSyncService;
import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.connection.ConnectionContext;
import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CustomerChangesStreamHandler;
import com.contextfabric.connector.provider.ProviderAccountDirectory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
class ReconciliationSource {

    private final ConnectorSyncService sync;
    private final CheckpointRepository checkpoints;

    ReconciliationSource(ConnectorSyncService sync, CheckpointRepository checkpoints) {
        this.sync = sync;
        this.checkpoints = checkpoints;
    }

    ConnectionContext requireStream(String tenantId, UUID sourceId, String streamName) {
        var connection = sync.requireStream(tenantId, sourceId, streamName);
        if (!ProviderAccountDirectory.PROVIDER.equals(connection.providerCode())
                || !CustomerChangesStreamHandler.STREAM_NAME.equals(streamName)) {
            throw new ConnectorAccessException(HttpStatus.BAD_REQUEST, "UNSUPPORTED_STREAM",
                    "Reconciliation is unavailable for this stream");
        }
        return connection;
    }

    ConnectorCheckpoint checkpoint(ConnectionContext connection, String streamName) {
        return checkpoints.findCheckpoint(connection.tenantId(), connection.sourceId(), streamName)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "Synchronize this stream before reconciliation"));
    }
}
