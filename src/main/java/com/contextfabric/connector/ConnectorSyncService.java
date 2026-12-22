package com.contextfabric.connector;

import java.util.UUID;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.connection.ConnectionContext;
import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.connection.SourceConnectionService;
import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import com.contextfabric.connector.sync.SyncPage;
import com.contextfabric.connector.sync.SyncPageWriter;
import com.contextfabric.connector.sync.SyncResult;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

@Service
public class ConnectorSyncService {

    private final SourceConnectionService connections;
    private final CheckpointRepository checkpoints;
    private final ConnectorStreamRegistry streams;
    private final SyncPageWriter writer;

    public ConnectorSyncService(SourceConnectionService connections, CheckpointRepository checkpoints,
                                ConnectorStreamRegistry streams, SyncPageWriter writer) {
        this.connections = connections;
        this.checkpoints = checkpoints;
        this.streams = streams;
        this.writer = writer;
    }

    public SyncResult synchronize(String tenantId, UUID sourceId, String streamName) {
        return writer.persistPage(fetchPage(tenantId, sourceId, streamName));
    }

    public ConnectionContext requireStream(String tenantId, UUID sourceId, String streamName) {
        var connection = connections.resolve(tenantId, sourceId);
        if (!connection.supportedStreams().contains(streamName)) {
            throw new ConnectorAccessException(HttpStatus.BAD_REQUEST, "UNSUPPORTED_STREAM",
                    "Unsupported connector stream for this account");
        }
        return connection.context();
    }

    public SyncPage fetchPage(String tenantId, UUID sourceId, String streamName) {
        var connection = requireStream(tenantId, sourceId, streamName);
        var handler = streams.resolve(connection.providerCode(), streamName);
        ConnectorCheckpoint checkpoint = checkpoints.getOrCreateCheckpoint(tenantId, sourceId, streamName);
        var page = handler.fetch(connection, checkpoint.cursorValue());
        return new SyncPage(checkpoint, page.events(), page.nextCursor(), page.hasMore());
    }
}
