package com.contextfabric.connector;

import java.util.UUID;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.crm.CrmChangePage;
import com.contextfabric.connector.crm.CrmEventAdapter;
import com.contextfabric.connector.crm.CrmHttpClient;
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

    public static final String STREAM = "customer-changes";

    private final SourceService sources;
    private final CheckpointRepository checkpoints;
    private final CrmHttpClient client;
    private final CrmEventAdapter adapter;
    private final SyncPageWriter writer;

    public ConnectorSyncService(SourceService sources, CheckpointRepository checkpoints, CrmHttpClient client,
                                CrmEventAdapter adapter, SyncPageWriter writer) {
        this.sources = sources;
        this.checkpoints = checkpoints;
        this.client = client;
        this.adapter = adapter;
        this.writer = writer;
    }

    public SyncResult synchronize(String tenantId, UUID sourceId) {
        return writer.persistPage(fetchPage(tenantId, sourceId));
    }

    public void requireRestSource(String tenantId, UUID sourceId) {
        var source = sources.get(tenantId, sourceId);
        if (source.type() != SourceType.REST || source.status() != SourceStatus.REGISTERED) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Customer sync requires a registered REST source");
        }
    }

    public SyncPage fetchPage(String tenantId, UUID sourceId) {
        requireRestSource(tenantId, sourceId);
        ConnectorCheckpoint checkpoint = checkpoints.getOrCreateCheckpoint(tenantId, sourceId, STREAM);
        CrmChangePage page = client.fetch(checkpoint.cursorValue());
        var events = page.items().stream().map(adapter::adapt).toList();
        return new SyncPage(checkpoint, events, page.nextCursor(), page.hasMore());
    }
}
