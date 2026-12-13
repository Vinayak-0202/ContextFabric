package com.contextfabric.source;

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.contextfabric.tenant.TenantNotFoundException;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;


@Repository
public class JdbcSourceRepository
        implements SourceRepository {

    private static final RowMapper<Source> SOURCE_MAPPER = (row, rowNum) -> new Source(
            row.getObject("id", UUID.class),
            row.getString("tenant_id"),
            row.getString("name"),
            SourceType.valueOf(row.getString("type")),
            SourceStatus.valueOf(row.getString("status"))
    );

    private final JdbcClient jdbcClient;

    public JdbcSourceRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }


    @Override
    public Source save(Source source) {
        try {
            jdbcClient.sql("""
                    INSERT INTO sources (id, tenant_id, name, type, status)
                    VALUES (:id, :tenantId, :name, :type, :status)
                    """)
                    .param("id", source.id())
                    .param("tenantId", source.tenantId())
                    .param("name", source.name())
                    .param("type", source.type().name())
                    .param("status", source.status().name())
                    .update();
        } catch (DataIntegrityViolationException exception) {
            // The sources table has one foreign key, from tenant_id to tenants.id.
            if (exception.getMostSpecificCause() instanceof SQLException cause
                    && "23503".equals(cause.getSQLState())) {
                throw new TenantNotFoundException(exception);
            }
            throw exception;
        }
        return source;
    }

    
    @Override
    public Optional<Source> findByTenantIdAndId(String tenantId, UUID sourceId) {
        return jdbcClient.sql("""
                SELECT id, tenant_id, name, type, status
                FROM sources
                WHERE tenant_id = :tenantId
                  AND id = :sourceId
                """)
                .param("tenantId", tenantId)
                .param("sourceId", sourceId)
                .query(SOURCE_MAPPER)
                .optional();
    }

    @Override
    public List<Source> findAllByTenantId(String tenantId) { 
        
        return jdbcClient.sql("""
                SELECT id, tenant_id, name, type, status
                FROM sources
                WHERE tenant_id = :tenantId
                ORDER BY id
                """)
                .param("tenantId", tenantId)
                .query(SOURCE_MAPPER)
                .list();
    }
}
