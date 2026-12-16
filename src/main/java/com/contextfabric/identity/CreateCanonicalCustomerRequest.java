package com.contextfabric.identity;

import java.util.UUID;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import tools.jackson.databind.annotation.JsonDeserialize;

public record CreateCanonicalCustomerRequest(
        @NotNull UUID sourceCustomerId,
        @NotBlank @Size(max = 200) @Pattern(regexp = "[^\\x00]*")
        @JsonDeserialize(using = LinkIdentityRequest.EvidenceRefDeserializer.class)
        String evidenceRef
) {}
