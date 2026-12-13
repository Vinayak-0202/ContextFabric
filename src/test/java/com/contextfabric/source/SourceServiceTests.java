package com.contextfabric.source;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.tenant.TenantNotFoundException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
class SourceServiceTests {

	@Autowired
	private SourceService service;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private PlatformTransactionManager transactionManager;

	private final String firstTenant = "T-" + UUID.randomUUID();
	private final String secondTenant = "T-" + UUID.randomUUID();

	@BeforeEach
	void seedTenants() {
		jdbcClient.sql("INSERT INTO tenants (id, name) VALUES (:first, :name), (:second, :name)")
				.param("first", firstTenant)
				.param("second", secondTenant)
				.param("name", "Service Test Tenant")
				.update();
	}

	@AfterEach
	void removeFixtures() {
		jdbcClient.sql("DELETE FROM sources WHERE tenant_id IN (:first, :second)")
				.param("first", firstTenant)
				.param("second", secondTenant)
				.update();
		jdbcClient.sql("DELETE FROM tenants WHERE id IN (:first, :second)")
				.param("first", firstTenant)
				.param("second", secondTenant)
				.update();
	}

	@Test
	void preservesAllConcurrentRegistrations() throws Exception {
		List<Future<SourceResponse>> registrations = new ArrayList<>();
		try (var executor = Executors.newFixedThreadPool(8)) {
			for (int index = 0; index < 200; index++) {
				String tenantId = index % 2 == 0 ? firstTenant : secondTenant;
				registrations.add(executor.submit(() -> service.register(tenantId,
						new RegisterSourceRequest("CRM", SourceType.REST))));
			}
			for (Future<SourceResponse> registration : registrations) {
				SourceResponse source = registration.get();
				assertThat(service.get(source.tenantId(), source.id())).isEqualTo(source);
			}
		}
		assertThat(service.list(firstTenant)).hasSize(100).extracting(SourceResponse::id).doesNotHaveDuplicates();
		assertThat(service.list(secondTenant)).hasSize(100).extracting(SourceResponse::id).doesNotHaveDuplicates();
	}

	@Test
	void tenantMustMatchOnLookup() {
		SourceResponse source = service.register(firstTenant, new RegisterSourceRequest("CRM", SourceType.REST));
		assertThatThrownBy(() -> service.get(secondTenant, source.id()))
				.isInstanceOf(SourceNotFoundException.class);
		assertThat(service.list(secondTenant)).isEmpty();
	}

	@Test
	void rollsBackEarlierRegistrationWhenLaterRegistrationFails() {
		String unknownTenant = UUID.randomUUID().toString();
		RegisterSourceRequest request = new RegisterSourceRequest("CRM", SourceType.REST);
		TransactionTemplate transaction = new TransactionTemplate(transactionManager);

		assertThatThrownBy(() -> transaction.executeWithoutResult(status -> {
			SourceResponse first = service.register(firstTenant, request);
			assertThat(service.get(firstTenant, first.id())).isEqualTo(first);
			service.register(unknownTenant, request);
		})).isInstanceOf(TenantNotFoundException.class);

		assertThat(service.list(firstTenant)).isEmpty();
	}

}
