package com.contextfabric.connector;

import java.util.UUID;

import com.contextfabric.connector.checkpoint.CheckpointRepository;
import com.contextfabric.connector.checkpoint.ConnectorCheckpoint;
import com.contextfabric.connector.crm.CrmChangePage;
import com.contextfabric.connector.crm.CrmEventAdapter;
import com.contextfabric.connector.crm.CrmHttpClient;
import com.contextfabric.connector.sync.SyncPageWriter;
import com.contextfabric.connector.sync.SyncResult;
import com.contextfabric.source.SourceService;
import com.contextfabric.source.SourceType;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ConnectorSyncService {

    private static final String STREAM = "customer-changes";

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

        if (sources.get(tenantId, sourceId).type() != SourceType.REST) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Customer sync requires a REST source");
        }
        ConnectorCheckpoint checkpoint = checkpoints.getOrCreateCheckpoint(tenantId, sourceId, STREAM);
        CrmChangePage page = client.fetch(checkpoint.cursorValue());
        var events = page.items().stream().map(adapter::adapt).toList();
        return writer.persistPage(checkpoint, events, page.nextCursor(), page.hasMore());
    }
}
