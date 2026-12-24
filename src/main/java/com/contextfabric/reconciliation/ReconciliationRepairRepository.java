package com.contextfabric.reconciliation;

import java.util.UUID;

public interface ReconciliationRepairRepository {

    void insert(String tenantId, UUID sourceId, ReconciliationRepairResponse repair);
}
