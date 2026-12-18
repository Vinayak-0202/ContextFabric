package com.contextfabric.connector.webhook;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Properties;
import java.util.UUID;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Standalone lab sender. Run with Java 21 from the repository root. */
public class MockWebhookSender {

    private static final String TICKET = """
            {
              "eventId": "SUP-EVT-501",
              "type": "ticket.created",
              "data": {
                "ticketId": "SUP-501",
                "customerId": "CONTACT-902",
                "subject": "Product delivery delayed",
                "priority": "HIGH",
                "status": "OPEN",
                "sourceVersion": 1
              }
            }
            """;

    public static void main(String[] args) throws Exception {
        if (args.length < 2 || args.length > 3) {
            throw new IllegalArgumentException("Usage: MockWebhookSender.java <tenantId> <sourceId> [event.json]");
        }
        String tenantId = URLEncoder.encode(args[0], StandardCharsets.UTF_8).replace("+", "%20");
        UUID sourceId = UUID.fromString(args[1]);
        String secret = loadSecret(sourceId);
        byte[] body = args.length == 3 ? Files.readAllBytes(Path.of(args[2])) : TICKET.getBytes(StandardCharsets.UTF_8);
        String timestamp = Long.toString(Instant.now().getEpochSecond());
        int port = Integer.getInteger("contextfabric.port", 8081);
        URI endpoint = URI.create("http://127.0.0.1:" + port + "/api/v1/tenants/" + tenantId
                + "/sources/" + sourceId + "/webhooks");
        HttpRequest request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Webhook-Timestamp", timestamp)
                .header("X-Webhook-Signature", sign(secret, timestamp, body))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            System.out.println("HTTP " + response.statusCode());
            System.out.println(response.body());
        }
    }

    private static String loadSecret(UUID sourceId) throws IOException {
        Properties keys = new Properties();
        try (var input = Files.newInputStream(Path.of(".env.webhooks"))) {
            keys.load(input);
        }
        String secret = keys.getProperty("contextfabric.webhook.secrets." + sourceId);
        if (secret == null || secret.isBlank()) {
            throw new IllegalArgumentException("Configure this source in .env.webhooks first");
        }
        return secret;
    }

    static String sign(String secret, String timestamp, byte[] body) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
        mac.update((byte) '.');
        return "sha256=" + HexFormat.of().formatHex(mac.doFinal(body));
    }
}
