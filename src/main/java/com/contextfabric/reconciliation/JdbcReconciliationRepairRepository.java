package com.contextfabric.reconciliation;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class JdbcReconciliationRepairRepository implements ReconciliationRepairRepository {

    private final JdbcClient jdbc;
    private final JsonMapper json;

    public JdbcReconciliationRepairRepository(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void insert(String tenantId, UUID sourceId, ReconciliationRepairResponse repair) {
        var ids = repair.results().stream().map(ReconciliationRepairResponse.Result::externalEventId).toList();
        int written = jdbc.sql("""
                INSERT INTO reconciliation_repairs
                    (id, tenant_id, source_id, stream_name, captured_revision, requested_event_ids,
                     inserted_count, already_present_count, results)
                VALUES (:id, :tenant, :source, :stream, :revision, CAST(:ids AS jsonb),
                        :inserted, :present, CAST(:results AS jsonb))
                """)
                .param("id", repair.repairId())
                .param("tenant", tenantId)
                .param("source", sourceId)
                .param("stream", repair.streamName())
                .param("revision", repair.checkpointRevision())
                .param("ids", json.writeValueAsString(ids))
                .param("inserted", repair.inserted())
                .param("present", repair.alreadyPresent())
                .param("results", json.writeValueAsString(repair.results()))
                .update();
        if (written != 1) {
            throw new IllegalStateException("Repair audit was not recorded");
        }
    }
}
