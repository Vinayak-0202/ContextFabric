package com.contextfabric.connector.crm;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.contextfabric.connector.connection.ConnectionContext;
import com.contextfabric.connector.connection.ConnectorAccessException;
import com.contextfabric.connector.credential.CredentialProvider;
import com.contextfabric.connector.ratelimit.ProviderRateLimitException;
import com.contextfabric.connector.ratelimit.ProviderRateLimiter;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

@Component
public class CrmHttpClient {

    private final HttpClient client;
    private final CredentialProvider credentials;
    private final ProviderRateLimiter rateLimiter;
    private final JsonMapper json;
    private final String baseUrl;
    private final int pageSize;
    private final Duration requestTimeout;

    public CrmHttpClient(JsonMapper json, CredentialProvider credentials, ProviderRateLimiter rateLimiter,
                         @Value("${contextfabric.crm.base-url}") String baseUrl,
                         @Value("${contextfabric.crm.page-size}") int pageSize,
                         @Value("${contextfabric.crm.connect-timeout}") Duration connectTimeout,
                         @Value("${contextfabric.crm.request-timeout}") Duration requestTimeout) {
        if (pageSize < 1 || pageSize > 100 || requestTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("CRM requires a page size of 1–100 and a positive request timeout");
        }
        if (!baseUrl.matches("http://127[.]0[.]0[.]1(:[0-9]{1,5})?/mock-crm/?")
                || URI.create(baseUrl).getPort() > 65535 || URI.create(baseUrl).getPort() == 0) {
            throw new IllegalArgumentException("MOCK_CRM requires the configured loopback mock-crm endpoint");
        }
        this.credentials = credentials;
        this.rateLimiter = rateLimiter;
        this.client = HttpClient.newBuilder().connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER).build();
        this.json = json;
        this.baseUrl = baseUrl.replaceFirst("/+$", "");
        this.pageSize = pageSize;
        this.requestTimeout = requestTimeout;
    }

    public CrmChangePage fetchCustomers(ConnectionContext connection, String cursor) {
        return fetch(connection, "/customer-changes", cursor);
    }

    public CrmChangePage fetchOrders(ConnectionContext connection, String cursor) {
        return fetch(connection, "/order-changes", cursor);
    }

    CrmChangePage fetchCustomerHistory(ConnectionContext connection, String cursor, int limit) {
        // The scan writer records a repeated cursor as a durable terminal outcome.
        return fetch(connection, "/customer-changes", cursor, limit);
    }

    private CrmChangePage fetch(ConnectionContext connection, String path, String cursor) {
        var page = fetch(connection, path, cursor, pageSize);
        if (page.hasMore() && page.nextCursor().equals(cursor)) {
            throw CrmException.invalidPage();
        }
        return page;
    }

    private CrmChangePage fetch(ConnectionContext connection, String path, String cursor, int limit) {
        String query = cursor == null ? "" : "cursor=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8) + "&";
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path + "?" + query + "limit=" + limit))
                .header("Accept", "application/json")
                .header("X-Provider-Account", connection.providerAccountId())
                .header("Authorization", "Bearer " + credentials.resolve(connection.credentialRef()))
                .timeout(requestTimeout)
                .GET()
                .build();
        var permit = rateLimiter.acquire(connection);
        if (!permit.allowed()) {
            throw new ProviderRateLimitException(permit, false);
        }
        HttpResponse<byte[]> response = send(request);
        switch (response.statusCode()) {
            case 200 -> {
                try {
                    var page = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                            .readTree(response.body());
                    return CrmChangePage.fromJson(page, limit);
                } catch (JacksonException failure) {
                    throw CrmException.invalidPage();
                }
            }
            case 401, 403 -> throw new ConnectorAccessException(HttpStatus.BAD_GATEWAY, "PROVIDER_AUTH_FAILED",
                    "Provider rejected account access");
            case 429 -> {
                String retryAfter = response.headers().firstValue("Retry-After").orElse(null);
                var cooldown = rateLimiter.recordProviderLimit(connection, retryAfter);
                throw new ProviderRateLimitException(cooldown, true);
            }
            case 503 -> throw new CrmException(HttpStatus.SERVICE_UNAVAILABLE, "CRM is unavailable");
            case 504 -> throw new CrmException(HttpStatus.GATEWAY_TIMEOUT, "CRM request timed out");
            default -> throw new CrmException(HttpStatus.BAD_GATEWAY, "Unexpected CRM response status");
        }
    }

    private HttpResponse<byte[]> send(HttpRequest request) {
        // Bound the entire exchange, including a stalled response body.
        var pending = client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray());
        try {
            return pending.get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException failure) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new CrmException(HttpStatus.SERVICE_UNAVAILABLE, "CRM request interrupted");
        } catch (TimeoutException failure) {
            pending.cancel(true);
            throw new CrmException(HttpStatus.GATEWAY_TIMEOUT, "CRM request timed out");
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof HttpTimeoutException) {
                throw new CrmException(HttpStatus.GATEWAY_TIMEOUT, "CRM request timed out");
            }
            throw new CrmException(HttpStatus.BAD_GATEWAY, "Could not retrieve CRM changes");
        }
    }

    @PreDestroy
    void close() {
        client.close();
    }
}
