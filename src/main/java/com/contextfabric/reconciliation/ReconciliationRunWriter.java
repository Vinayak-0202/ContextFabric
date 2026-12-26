package com.contextfabric.reconciliation;

import java.util.HashSet;
import java.util.Objects;

import com.contextfabric.connector.stream.FetchedPage;
import com.contextfabric.ingestion.RawEventRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
class ReconciliationRunWriter {

    private final ReconciliationRunRepository runs;
    private final RawEventRepository receipts;
    private final ReconciliationComparator comparator;

    ReconciliationRunWriter(ReconciliationRunRepository runs, RawEventRepository receipts,
                            ReconciliationComparator comparator) {
        this.runs = runs;
        this.receipts = receipts;
        this.comparator = comparator;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public ReconciliationRunResponse commitPage(ReconciliationRun expected, FetchedPage page) {
        var run = runs.lock(expected);
        run.requireStep(expected.runRevision());
        if (!Objects.equals(run.nextScanCursor(), expected.nextScanCursor())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Scan position changed");
        }

        // A malformed traversal must not contribute a second copy of a page or event.
        String next = page.nextCursor();
        if (next.equals(run.nextScanCursor()) || runs.requestedBefore(run.id(), next)) {
            return runs.rejectPage(run, "CURSOR_CYCLE").response();
        }
        var ids = new HashSet<String>();
        for (var event : page.events()) {
            if (!ids.add(event.externalEventId())) {
                return runs.rejectPage(run, "DUPLICATE_EVENT_ID").response();
            }
        }
        if (runs.observedBefore(run.id(), ids)) {
            return runs.rejectPage(run, "DUPLICATE_EVENT_ID").response();
        }

        // One statement snapshot for this page. Other pages may see later receipts.
        var existing = receipts.findByExternalIdentities(run.tenantId(), run.sourceId(), ids);
        var comparison = comparator.classify(page.events(), existing);
        runs.savePage(run, next, comparison);

        if (next.equals(run.targetCursor())) {
            return runs.advance(run, next, comparison, ReconciliationRunStatus.COMPLETED, null).response();
        }
        if (!page.hasMore() || run.pagesProcessed() + 1 >= run.maxPages()) {
            String reason = page.hasMore() ? "PAGE_LIMIT_REACHED" : "END_OF_HISTORY";
            return runs.advance(run, next, comparison, ReconciliationRunStatus.INCONCLUSIVE, reason).response();
        }
        return runs.advance(run, next, comparison, ReconciliationRunStatus.RUNNING, null).response();
    }
}
