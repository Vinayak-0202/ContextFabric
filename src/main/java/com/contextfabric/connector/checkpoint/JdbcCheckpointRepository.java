package com.contextfabric.connector.checkpoint;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcCheckpointRepository implements CheckpointRepository {

    private final JdbcClient jdbc;

    public JdbcCheckpointRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public ConnectorCheckpoint getOrCreateCheckpoint(String tenantId, UUID sourceId, String streamName) {
        jdbc.sql("""
                INSERT INTO connector_checkpoints (tenant_id, source_id, stream_name)
                VALUES (:tenantId, :sourceId, :streamName)
                ON CONFLICT (tenant_id, source_id, stream_name) DO NOTHING
                """)
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("streamName", streamName)
                .update();
        return findCheckpoint(tenantId, sourceId, streamName).orElseThrow();
    }

    @Override
    public Optional<ConnectorCheckpoint> findCheckpoint(String tenantId, UUID sourceId, String streamName) {
        return selectCheckpoint(tenantId, sourceId, streamName, false);
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<ConnectorCheckpoint> lockCheckpoint(String tenantId, UUID sourceId, String streamName) {
        return selectCheckpoint(tenantId, sourceId, streamName, true);
    }

    private Optional<ConnectorCheckpoint> selectCheckpoint(String tenantId, UUID sourceId, String streamName,
                                                           boolean forUpdate) {
        return jdbc.sql("""
                SELECT tenant_id, source_id, stream_name, cursor_value, revision
                FROM connector_checkpoints
                WHERE tenant_id = :tenantId AND source_id = :sourceId AND stream_name = :streamName
                """ + (forUpdate ? "FOR UPDATE" : ""))
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .param("streamName", streamName)
                .query(ConnectorCheckpoint.class)
                .optional();
    }

    @Override
    public boolean advanceCheckpoint(ConnectorCheckpoint expected, String nextCursor) {
        return jdbc.sql("""
                UPDATE connector_checkpoints
                SET cursor_value = :nextCursor, revision = revision + 1, updated_at = clock_timestamp()
                WHERE tenant_id = :tenantId AND source_id = :sourceId AND stream_name = :streamName
                  AND revision = :revision
                """)
                .param("nextCursor", nextCursor)
                .param("tenantId", expected.tenantId())
                .param("sourceId", expected.sourceId())
                .param("streamName", expected.streamName())
                .param("revision", expected.revision())
                .update() == 1;
    }
}
