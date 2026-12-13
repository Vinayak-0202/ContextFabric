package com.contextfabric.tenant;

import java.util.Optional;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcTenantRepository implements TenantRepository {

	private final JdbcClient jdbcClient;

	public JdbcTenantRepository(JdbcClient jdbcClient) {
		this.jdbcClient = jdbcClient;
	}

	@Override
	public void insert(Tenant tenant) {
		jdbcClient.sql("INSERT INTO tenants (id, name) VALUES (:id, :name)")
				.param("id", tenant.id())
				.param("name", tenant.name())
				.update();
	}

	@Override
	public Optional<Tenant> findById(String id) {
		return jdbcClient.sql("SELECT id, name FROM tenants WHERE id = :id")
				.param("id", id)
				.query((row, rowNum) -> new Tenant(row.getString("id"), row.getString("name")))
				.optional();
	}
}
