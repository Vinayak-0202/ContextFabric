package com.contextfabric.connector.provider;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import com.contextfabric.connector.connection.ConnectorAccessException;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "contextfabric.mock-crm", ignoreUnknownFields = false)
public record ProviderAccountDirectory(Map<String, Grant> accounts) {

    public static final String PROVIDER = "MOCK_CRM";
    public static final String IDENTIFIER = "[a-z0-9][a-z0-9-]{0,199}";

    public record Grant(String tenantId, String credentialRef, Set<String> streams) {
        public Grant {
            if (tenantId == null || tenantId.isBlank() || tenantId.length() > 64
                    || credentialRef == null || !credentialRef.matches(IDENTIFIER)
                    || streams == null || streams.isEmpty() || streams.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Incomplete provider account grant");
            }
            streams = Set.copyOf(streams);
        }
    }

    public ProviderAccountDirectory {
        accounts = accounts == null ? Map.of() : Map.copyOf(accounts);
        var references = new HashSet<String>();
        accounts.forEach((accountId, grant) -> {
            if (!accountId.matches(IDENTIFIER) || !references.add(grant.credentialRef())) {
                throw new IllegalArgumentException("Invalid provider account or reused credential reference");
            }
        });
    }

    public Grant require(String tenantId, String providerCode, String accountId) {
        Grant grant = accounts.get(accountId);
        if (!PROVIDER.equals(providerCode) || grant == null || !grant.tenantId().equals(tenantId)) {
            throw ConnectorAccessException.denied();
        }
        return grant;
    }
}
