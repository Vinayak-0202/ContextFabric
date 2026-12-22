package com.contextfabric.connector;

import java.util.UUID;

import javax.sql.DataSource;

import com.contextfabric.PostgresTestConfiguration;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
class SourceConnectionMigrationTests {

    @Test
    void upgradePausesOldJobsAndPreservesUnboundSourceAndCursor(@Autowired DataSource dataSource) {
        var jdbc = JdbcClient.create(dataSource);
        String schema = "upgrade_v9";
        Flyway.configure().dataSource(dataSource).schemas(schema).target("8").load().migrate();
        UUID source = UUID.randomUUID();
        jdbc.sql("INSERT INTO upgrade_v9.tenants(id, name) VALUES ('old', 'Existing tenant')").update();
        jdbc.sql("INSERT INTO upgrade_v9.sources(id, tenant_id, name, type) VALUES (?, 'old', 'Legacy', 'REST')")
                .param(source).update();
        jdbc.sql("""
                INSERT INTO upgrade_v9.connector_checkpoints(tenant_id, source_id, stream_name, cursor_value, revision)
                VALUES ('old', ?, 'customer-changes', 'old-cursor', 7)
                """).param(source).update();
        jdbc.sql("""
                INSERT INTO upgrade_v9.connector_sync_jobs
                    (tenant_id, source_id, stream_name, enabled, interval_seconds, lease_token, lease_until)
                VALUES ('old', ?, 'customer-changes', true, 30, ?, now() + interval '1 hour')
                """).param(source).param(UUID.randomUUID()).update();

        Flyway.configure().dataSource(dataSource).schemas(schema).target("9").load().migrate();

        assertThat(jdbc.sql("""
                SELECT source_id FROM upgrade_v9.connector_sync_jobs
                WHERE NOT enabled AND lease_token IS NULL AND lease_until IS NULL
                """).query(UUID.class).single()).isEqualTo(source);
        assertThat(jdbc.sql("SELECT cursor_value FROM upgrade_v9.connector_checkpoints WHERE revision=7")
                .query(String.class).single()).isEqualTo("old-cursor");
        assertThat(jdbc.sql("SELECT count(*) FROM upgrade_v9.source_connections").query(Long.class).single()).isZero();
    }
}
