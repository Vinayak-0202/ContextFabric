package com.contextfabric.source;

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
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@Import(PostgresTestConfiguration.class)
@AutoConfigureMockMvc
@Transactional
class SourceApiTests {

	@Autowired
	private MockMvc mvc;

	@Autowired
	private JdbcClient jdbcClient;

	@Test
	void registersAndRetrievesSource() throws Exception {
		String tenantId = seedTenant();
		String path = sourcesPath(tenantId);
		MvcResult registration = mvc.perform(post(path)
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"name\":\"Primary CRM\",\"type\":\"REST\"}"))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.tenantId").value(tenantId))
				.andExpect(jsonPath("$.name").value("Primary CRM"))
				.andExpect(jsonPath("$.type").value("REST"))
				.andExpect(jsonPath("$.status").value("REGISTERED"))
				.andReturn();
		String body = registration.getResponse().getContentAsString();
		String id = JsonPath.read(body, "$.id");
		assertThat(UUID.fromString(id)).isNotNull();
		String location = "http://localhost" + path + "/" + id;
		assertThat(registration.getResponse().getHeader("Location")).isEqualTo(location);
		mvc.perform(get(location)).andExpect(status().isOk()).andExpect(content().json(body));
	}

	@Test
	void listsOnlyRequestedTenantsSources() throws Exception {
		String tenantId = seedTenant();
		register(tenantId, "REST");
		register(tenantId, "WEBHOOK");
		register(seedTenant(), "REST");
		mvc.perform(get(sourcesPath(tenantId)))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.length()").value(2))
				.andExpect(jsonPath("$[0].tenantId").value(tenantId))
				.andExpect(jsonPath("$[1].tenantId").value(tenantId));
	}

	@Test
	void returnsEmptyListForTenantWithoutSources() throws Exception {
		mvc.perform(get(sourcesPath(seedTenant())))
				.andExpect(status().isOk()).andExpect(content().json("[]"));
	}

	@Test
	void returnsNotFoundWhenListingSourcesForUnknownTenant() throws Exception {
		mvc.perform(get(sourcesPath(UUID.randomUUID().toString())))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.detail").value("Tenant not found"));
	}

	@Test
	void cannotRetrieveAnotherTenantsSource() throws Exception {
		String id = register(seedTenant(), "REST");
		mvc.perform(get(sourcesPath(seedTenant()) + "/" + id))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.detail").value("Source not found for this tenant"));
	}

	@Test
	void returnsNotFoundForUnknownSource() throws Exception {
		mvc.perform(get(sourcesPath("T-001") + "/" + UUID.randomUUID()))
				.andExpect(status().isNotFound());
	}

	@Test
	void rejectsRegistrationForUnknownTenant() throws Exception {
		mvc.perform(post(sourcesPath("T-" + UUID.randomUUID()))
				.contentType(MediaType.APPLICATION_JSON)
				.content("""
						{"name":"Primary CRM","type":"REST"}
						"""))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.detail").value("Tenant not found"));
	}

	@Test
	void rejectsMalformedSourceId() throws Exception {
		mvc.perform(get(sourcesPath("T-001") + "/not-a-uuid"))
				.andExpect(status().isBadRequest());
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"{\"name\":\"\",\"type\":\"REST\"}",
			"{\"name\":\"   \",\"type\":\"REST\"}",
			"{\"type\":\"REST\"}",
			"{\"name\":null,\"type\":\"REST\"}",
			"{\"name\":\"CRM\"}",
			"{\"name\":\"CRM\",\"type\":null}",
			"{\"name\":\"CRM\",\"type\":\"FTP\"}",
			"{\"name\":\"CRM\",\"type\":0}",
			"{", "null", ""
	})
	void rejectsInvalidRegistrationWithoutStoringIt(String body) throws Exception {
		String path = sourcesPath(seedTenant());
		mvc.perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body))
				.andExpect(status().isBadRequest());
		mvc.perform(get(path)).andExpect(content().json("[]"));
	}

	private String seedTenant() {
		String tenantId = "T-" + UUID.randomUUID();
		jdbcClient.sql("INSERT INTO tenants (id, name) VALUES (:id, :name)")
				.param("id", tenantId)
				.param("name", "API Test Tenant")
				.update();
		return tenantId;
	}

	private String register(String tenantId, String type) throws Exception {
		MvcResult result = mvc.perform(post(sourcesPath(tenantId))
				.contentType(MediaType.APPLICATION_JSON)
				.content("{\"name\":\"Integration\",\"type\":\"" + type + "\"}"))
				.andExpect(status().isCreated()).andReturn();
		return JsonPath.read(result.getResponse().getContentAsString(), "$.id");
	}

	private String sourcesPath(String tenantId) {
		return "/api/v1/tenants/" + tenantId + "/sources";
	}

}
