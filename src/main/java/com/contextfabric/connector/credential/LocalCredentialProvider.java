package com.contextfabric.connector.credential;

import java.util.Locale;

import com.contextfabric.connector.connection.ConnectorAccessException;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class LocalCredentialProvider implements CredentialProvider {

    private final Environment environment;

    public LocalCredentialProvider(Environment environment) {
        this.environment = environment;
    }

    @Override
    public String resolve(String credentialRef) {
        String key = "CF_PROVIDER_TOKEN_" + credentialRef.toUpperCase(Locale.ROOT).replace('-', '_');
        String value = environment.getProperty(key);
        if (value == null || !value.matches("[A-Za-z0-9._~+/-]{1,4096}={0,2}")) {
            throw new ConnectorAccessException(HttpStatus.SERVICE_UNAVAILABLE,
                    "CREDENTIAL_UNAVAILABLE", "Provider credential unavailable");
        }
        return value;
    }
}
