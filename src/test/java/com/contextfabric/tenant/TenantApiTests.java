package com.contextfabric.tenant;

import java.util.UUID;

import com.contextfabric.PostgresTestConfiguration;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.transaction.annotation.Transactional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
@AutoConfigureMockMvc
@Transactional
class TenantApiTests {

	private static final String TENANTS = "/api/v1/tenants";

	@Autowired
	private MockMvc mvc;

	@Autowired
	private JdbcClient jdbcClient;

	@Test
	void createsTenantWithUuidAndRetrievesItAtLocation() throws Exception {
		MvcResult creation = mvc.perform(post(TENANTS)
				.contentType(MediaType.APPLICATION_JSON)
				.content("""
						{"name":"RetailCo"}
						"""))
				.andExpect(status().isCreated())
				.andExpect(header().exists("Location"))
				.andExpect(jsonPath("$.name").value("RetailCo"))
				.andReturn();

		String body = creation.getResponse().getContentAsString();
		String id = JsonPath.read(body, "$.id");
		assertThat(UUID.fromString(id).version()).isEqualTo(4);
		String location = creation.getResponse().getHeader("Location");
		assertThat(location).isEqualTo("http://localhost" + TENANTS + "/" + id);

		mvc.perform(get(location))
				.andExpect(status().isOk())
				.andExpect(content().json(body));

		mvc.perform(post(TENANTS + "/{tenantId}/sources", id)
				.contentType(MediaType.APPLICATION_JSON)
				.content("""
						{"name":"Retail Events","type":"WEBHOOK"}
						"""))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.tenantId").value(id));
	}

	@Test
	void retrievesExistingNonUuidTenantId() throws Exception {
		String id = "T-" + UUID.randomUUID();
		jdbcClient.sql("INSERT INTO tenants (id, name) VALUES (:id, 'Legacy Tenant')")
				.param("id", id)
				.update();

		mvc.perform(get(TENANTS + "/{tenantId}", id))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.id").value(id))
				.andExpect(jsonPath("$.name").value("Legacy Tenant"));
	}

	@Test
	void returnsProblemDetailsForMissingTenant() throws Exception {
		mvc.perform(get(TENANTS + "/{tenantId}", UUID.randomUUID()))
				.andExpect(status().isNotFound())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
				.andExpect(jsonPath("$.detail").value("Tenant not found"));
	}

	@ParameterizedTest
	@ValueSource(strings = {"{}", "{\"name\":null}", "{\"name\":\"   \"}"})
	void rejectsMissingOrBlankName(String body) throws Exception {
		mvc.perform(post(TENANTS).contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isBadRequest());
	}

	@Test
	void rejectsNameLongerThanDatabaseLimit() throws Exception {
		mvc.perform(post(TENANTS)
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"name\":\"" + "a".repeat(121) + "\"}"))
				.andExpect(status().isBadRequest());
	}
}
