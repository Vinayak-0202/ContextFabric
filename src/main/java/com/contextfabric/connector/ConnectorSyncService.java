package com.contextfabric.connector;

import java.util.List;
import java.util.UUID;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.stream.ConnectorStreamHandler;
import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import com.contextfabric.connector.sync.SyncPage;
import com.contextfabric.connector.sync.SyncPageWriter;
import com.contextfabric.connector.sync.SyncResult;
import com.contextfabric.source.SourceService;
import com.contextfabric.source.SourceStatus;
import com.contextfabric.source.SourceType;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ConnectorSyncService {

    private final SourceService sources;
    private final CheckpointRepository checkpoints;
    private final ConnectorStreamRegistry streams;
    private final SyncPageWriter writer;

    public ConnectorSyncService(SourceService sources, CheckpointRepository checkpoints,
                                ConnectorStreamRegistry streams, SyncPageWriter writer) {
        this.sources = sources;
        this.checkpoints = checkpoints;
        this.streams = streams;
        this.writer = writer;
    }

    public SyncResult synchronize(String tenantId, UUID sourceId, String streamName) {
        return writer.persistPage(fetchPage(tenantId, sourceId, streamName));
    }

    public List<String> supportedStreams(String tenantId, UUID sourceId) {
        requireRestSource(tenantId, sourceId);
        return streams.supportedStreams();
    }

    public ConnectorStreamHandler requireStream(String tenantId, UUID sourceId, String streamName) {
        requireRestSource(tenantId, sourceId);
        return streams.resolve(streamName);
    }

    private void requireRestSource(String tenantId, UUID sourceId) {
        var source = sources.get(tenantId, sourceId);
        if (source.type() != SourceType.REST || source.status() != SourceStatus.REGISTERED) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Sync requires a registered REST source");
        }
    }

    public SyncPage fetchPage(String tenantId, UUID sourceId, String streamName) {
        var handler = requireStream(tenantId, sourceId, streamName);
        ConnectorCheckpoint checkpoint = checkpoints.getOrCreateCheckpoint(tenantId, sourceId, streamName);
        var page = handler.fetch(checkpoint.cursorValue());
        return new SyncPage(checkpoint, page.events(), page.nextCursor(), page.hasMore());
    }
}
