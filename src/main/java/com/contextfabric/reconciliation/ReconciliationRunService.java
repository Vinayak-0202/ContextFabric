package com.contextfabric.reconciliation;

import java.util.List;
import java.util.UUID;

import com.contextfabric.connector.crm.CustomerChangesStreamHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ReconciliationRunService {

    private final ReconciliationSource source;
    private final CustomerChangesStreamHandler customers;
    private final ReconciliationRunRepository runs;
    private final ReconciliationRunWriter writer;
    private final int pageSize;
    private final int maxPages;

    ReconciliationRunService(ReconciliationSource source, CustomerChangesStreamHandler customers,
                             ReconciliationRunRepository runs, ReconciliationRunWriter writer,
                             @Value("${contextfabric.crm.page-size}") int pageSize,
                             @Value("${contextfabric.reconciliation.max-pages}") int maxPages) {
        if (maxPages < 1 || maxPages > 10000) {
            throw new IllegalArgumentException("Reconciliation max-pages must be between 1 and 10000");
        }
        this.source = source;
        this.customers = customers;
        this.runs = runs;
        this.writer = writer;
        this.pageSize = pageSize;
        this.maxPages = maxPages;
    }

    public ReconciliationRunResponse start(String tenantId, UUID sourceId, String streamName,
                                           ReconciliationExecutionMode mode) {
        var connection = source.requireStream(tenantId, sourceId, streamName);
        var target = source.checkpoint(connection, streamName);
        if (target.revision() < 1 || target.cursorValue() == null || target.cursorValue().isBlank()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "A successful sync is required before scanning");
        }
        return runs.create(target, pageSize, maxPages, mode).response();
    }

    @Transactional(propagation = Propagation.NEVER)
    public ReconciliationRunResponse step(String tenantId, UUID sourceId, String streamName,
                                          UUID id, long expectedRevision) {
        var connection = source.requireStream(tenantId, sourceId, streamName);
        var run = runs.get(tenantId, sourceId, streamName, id);
        run.requireStep(expectedRevision);
        var page = customers.fetchHistory(connection, run.nextScanCursor(), run.pageSize());
        return writer.commitPage(run, page);
    }

    public ReconciliationRunResponse progress(String tenantId, UUID sourceId, String streamName, UUID id) {
        source.requireStream(tenantId, sourceId, streamName);
        return runs.get(tenantId, sourceId, streamName, id).progress();
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public ReconciliationDiscrepancies discrepancies(String tenantId, UUID sourceId, String streamName,
                                                     UUID id, String after, int limit) {
        source.requireStream(tenantId, sourceId, streamName);
        var run = runs.get(tenantId, sourceId, streamName, id);
        var items = runs.discrepancies(run.id(), after, limit + 1);
        boolean more = items.size() > limit;
        var visible = more ? List.copyOf(items.subList(0, limit)) : items;
        return new ReconciliationDiscrepancies(id, run.status(), run.status() != ReconciliationRunStatus.COMPLETED,
                visible, more ? visible.getLast().externalEventId() : null);
    }
}
