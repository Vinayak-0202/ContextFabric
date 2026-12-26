package com.contextfabric.reconciliation;

import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.crm.CrmException;
import com.contextfabric.connector.crm.CustomerChangesStreamHandler;
import com.contextfabric.connector.ratelimit.ProviderRateLimitException;
import com.contextfabric.connector.stream.FetchedPage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
public class ReconciliationRunJobRunner {

    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationRunJobRunner.class);

    private final ReconciliationRunRepository runs;
    private final ReconciliationSource source;
    private final CustomerChangesStreamHandler customers;
    private final ReconciliationRunWriter writer;
    private final ReconciliationRetryPolicy retries;

    ReconciliationRunJobRunner(ReconciliationRunRepository runs, ReconciliationSource source,
                               CustomerChangesStreamHandler customers, ReconciliationRunWriter writer,
                               ReconciliationRetryPolicy retries) {
        this.runs = runs;
        this.source = source;
        this.customers = customers;
        this.writer = writer;
        this.retries = retries;
    }

    @Transactional(propagation = Propagation.NEVER)
    public void runOnce() {
        runs.claimNext().ifPresent(claim -> {
            try {
                execute(claim);
            } catch (StaleReconciliationLeaseException stale) {
                LOG.warn("Discarded expired reconciliation claim for run {}", claim.id());
            }
        });
    }

    private void execute(ReconciliationRun claim) {
        FetchedPage page;
        try {
            var connection = source.requireStream(claim.tenantId(), claim.sourceId(), claim.streamName());
            page = customers.fetchHistory(connection, claim.nextScanCursor(), claim.pageSize());
        } catch (ConnectorAccessException | CrmException | ProviderRateLimitException failure) {
            var decision = retries.decide(failure, claim.consecutiveFailures());
            runs.recordFailure(claim, decision);
            LOG.info("Reconciliation run {} recorded {}", claim.id(), decision.code());
            return;
        }
        var progress = writer.commitPage(claim, page);
        LOG.debug("Reconciliation run {} reached revision {} ({})",
                claim.id(), progress.runRevision(), progress.status());
    }
}
