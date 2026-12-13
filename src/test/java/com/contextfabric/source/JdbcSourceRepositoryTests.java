package com.contextfabric.source;

import java.util.UUID;

import com.contextfabric.PostgresTestConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
@Transactional
class JdbcSourceRepositoryTests {

    @Autowired
    private SourceRepository repository;

    @Autowired
    private JdbcClient jdbcClient;

    @Test
    void roundTripsSourcesAndScopesReadsToTheTenant() {
        String firstTenant = "test-owner's-" + UUID.randomUUID();
        String secondTenant = "test-other-" + UUID.randomUUID();
        for (String tenantId : new String[] {firstTenant, secondTenant}) {
            jdbcClient.sql("INSERT INTO tenants (id, name) VALUES (:id, :name)")
                    .param("id", tenantId)
                    .param("name", "Repository Test Tenant")
                    .update();
        }

        Source first = new Source(UUID.randomUUID(), firstTenant, "Owner's CRM", SourceType.REST,
                SourceStatus.REGISTERED);
        Source second = new Source(UUID.randomUUID(), secondTenant, "Support webhook", SourceType.WEBHOOK,
                SourceStatus.REGISTERED);

        assertThat(repository.save(first)).isEqualTo(first);
        assertThat(repository.save(second)).isEqualTo(second);

        assertThat(repository.findByTenantIdAndId(firstTenant, first.id())).contains(first);
        assertThat(repository.findByTenantIdAndId(secondTenant, first.id())).isEmpty();
        assertThat(repository.findAllByTenantId(firstTenant)).containsExactly(first);
        assertThat(repository.findAllByTenantId(secondTenant)).containsExactly(second);
    }
}
