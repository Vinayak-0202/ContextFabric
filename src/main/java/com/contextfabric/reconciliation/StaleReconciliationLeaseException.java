package com.contextfabric.reconciliation;

class StaleReconciliationLeaseException extends RuntimeException {
    StaleReconciliationLeaseException() {
        super("Reconciliation lease expired or was superseded");
    }
}
