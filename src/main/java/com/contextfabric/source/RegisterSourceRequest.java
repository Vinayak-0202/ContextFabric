package com.contextfabric.source;

import com.contextfabric.connector.provider.ProviderAccountDirectory;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record RegisterSourceRequest(
		@NotBlank(message = "Source name must not be blank") 
		@Size(max = 120)
		String name,
		@NotNull(message = "Source type is required") SourceType type,
		@Valid Connection connection) {

	public RegisterSourceRequest(String name, SourceType type) {
		this(name, type, null);
	}

	public record Connection(
			@NotNull @Pattern(regexp = "[A-Z][A-Z0-9_]{0,49}") String providerCode,
			@NotNull @Pattern(regexp = ProviderAccountDirectory.IDENTIFIER) String accountId) {

		@JsonAnySetter
		public void rejectUnknown(String field, Object value) {
			throw new IllegalArgumentException("Unsupported connection field");
		}
	}

	@JsonAnySetter
	public void rejectUnknown(String field, Object value) {
		throw new IllegalArgumentException("Unsupported source field");
	}
}
