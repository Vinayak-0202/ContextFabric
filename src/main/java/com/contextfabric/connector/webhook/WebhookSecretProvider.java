package com.contextfabric.connector.webhook;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;

import javax.crypto.spec.SecretKeySpec;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("contextfabric.webhook")
public class WebhookSecretProvider {

    private final Map<UUID, String> secrets;

    public WebhookSecretProvider(Map<UUID, String> secrets) {
        this.secrets = secrets == null ? Map.of() : Map.copyOf(secrets);
        if (this.secrets.values().stream().anyMatch(String::isBlank)
                || new HashSet<>(this.secrets.values()).size() != this.secrets.size()) {
            throw new IllegalArgumentException("Each configured webhook source requires a distinct nonblank secret");
        }
    }

    public SecretKeySpec forSource(UUID sourceId) {
        String secret = secrets.get(sourceId);
        if (secret == null) {
            throw new InvalidWebhookSignatureException();
        }
        return new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
    }
}
