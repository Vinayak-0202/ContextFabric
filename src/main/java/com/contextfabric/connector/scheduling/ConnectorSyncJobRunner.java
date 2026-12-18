package com.contextfabric.connector.scheduling;

import com.contextfabric.connector.ConnectorSyncService;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.sync.StaleCheckpointException;
import com.contextfabric.ingestion.EventConflictException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
public class ConnectorSyncJobRunner {

    private static final Logger LOG = LoggerFactory.getLogger(ConnectorSyncJobRunner.class);

    private final ConnectorSyncJobRepository jobs;
    private final ConnectorSyncService sync;
    private final ScheduledSyncPageWriter writer;
    private final ConnectorRetryPolicy retries;

    public ConnectorSyncJobRunner(ConnectorSyncJobRepository jobs, ConnectorSyncService sync,
                                  ScheduledSyncPageWriter writer, ConnectorRetryPolicy retries) {
        this.jobs = jobs;
        this.sync = sync;
        this.writer = writer;
        this.retries = retries;
    }

    // The claim must commit before HTTP. Only the page writer owns the completion transaction.
    @Transactional(propagation = Propagation.NEVER)
    public void runOnce() {
        jobs.claimNext().ifPresent(this::execute);
    }

    private void execute(ConnectorSyncClaim claim) {
        try {
            var page = sync.fetchPage(claim.tenantId(), claim.sourceId());
            writer.complete(claim, page);
        } catch (StaleSyncLeaseException failure) {
            LOG.warn("Lost sync lease for source {}", claim.sourceId());
        } catch (CrmException | StaleCheckpointException | EventConflictException failure) {
            var decision = retries.decide(failure, claim.consecutiveFailures());
            if (!jobs.markFailed(claim, decision)) {
                LOG.warn("Lost sync lease while recording failure for source {}", claim.sourceId());
            } else {
                LOG.warn("Sync for source {} ended with {}", claim.sourceId(), decision.errorCode());
            }
        }
    }
}
