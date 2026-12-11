package com.contextfabric.source;

import java.net.URI;
import java.util.List;
import java.util.UUID;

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
@RequestMapping("/api/v1/tenants/{tenantId}/sources")
public class SourceController {

	private final SourceService sourceService;

	public SourceController(SourceService sourceService) {
		this.sourceService = sourceService;
	}

	@PostMapping
	public ResponseEntity<SourceResponse> register(@PathVariable @NotBlank @Size(max = 64) String tenantId,
			@Valid @RequestBody RegisterSourceRequest request) {
		SourceResponse source = sourceService.register(tenantId, request);
		URI location = ServletUriComponentsBuilder.fromCurrentRequest()
				.path("/{sourceId}").buildAndExpand(source.id()).toUri();
		return ResponseEntity.created(location).body(source);
	}

	@GetMapping("/{sourceId}")
	public SourceResponse get(@PathVariable @NotBlank @Size(max = 64) String tenantId, @PathVariable UUID sourceId) {
		return sourceService.get(tenantId, sourceId);
	}

	@GetMapping
	public List<SourceResponse> list(@PathVariable @NotBlank @Size(max = 64) String tenantId) {
		return sourceService.list(tenantId);
	}

}
