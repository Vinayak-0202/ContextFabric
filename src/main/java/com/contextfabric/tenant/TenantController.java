package com.contextfabric.tenant;

import java.net.URI;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/api/v1/tenants")
public class TenantController {

	private final TenantService tenantService;

	public TenantController(TenantService tenantService) {
		this.tenantService = tenantService;
	}

	@PostMapping
	public ResponseEntity<TenantResponse> create(@Valid @RequestBody CreateTenantRequest request) {
		TenantResponse tenant = tenantService.create(request);
		URI location = ServletUriComponentsBuilder.fromCurrentRequest()
				.path("/{tenantId}").buildAndExpand(tenant.id()).toUri();
		return ResponseEntity.created(location).body(tenant);
	}

	@GetMapping("/{tenantId}")
	public TenantResponse get(@PathVariable @NotBlank @Size(max = 64) String tenantId) {
		return tenantService.get(tenantId);
	}
}
