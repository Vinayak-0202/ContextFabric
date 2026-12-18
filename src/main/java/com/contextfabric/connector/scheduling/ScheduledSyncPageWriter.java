package com.contextfabric.connector.scheduling;

import com.contextfabric.connector.sync.SyncPage;
import com.contextfabric.connector.sync.SyncPageWriter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ScheduledSyncPageWriter {

    private final ConnectorSyncJobRepository jobs;
    private final SyncPageWriter writer;

    public ScheduledSyncPageWriter(ConnectorSyncJobRepository jobs, SyncPageWriter writer) {
        this.jobs = jobs;
        this.writer = writer;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public void complete(ConnectorSyncClaim claim, SyncPage page) {
        var checkpoint = page.checkpoint();
        if (!claim.tenantId().equals(checkpoint.tenantId()) || !claim.sourceId().equals(checkpoint.sourceId())
                || !claim.streamName().equals(checkpoint.streamName()) || !jobs.lockOwnedJob(claim)) {
            throw new StaleSyncLeaseException();
        }

        var result = writer.persistPage(page);
        // Even with the row locked the lease can expire while a receipt waits on another writer.
        if (!jobs.markSucceeded(claim, result.hasMore() && result.fetched() > 0)) {
            throw new StaleSyncLeaseException();
        }
    }
}
