package com.contextfabric.source;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record RegisterSourceRequest(
		@NotBlank(message = "Source name must not be blank") 
		@Size(max = 120)
		String name,
		@NotNull(message = "Source type is required") SourceType type) {

}
