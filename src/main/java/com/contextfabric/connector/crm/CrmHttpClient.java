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
    private final JsonMapper json;
    private final String baseUrl;
    private final int pageSize;
    private final Duration requestTimeout;

    public CrmHttpClient(JsonMapper json,
                         @Value("${contextfabric.crm.base-url}") String baseUrl,
                         @Value("${contextfabric.crm.page-size}") int pageSize,
                         @Value("${contextfabric.crm.connect-timeout}") Duration connectTimeout,
                         @Value("${contextfabric.crm.request-timeout}") Duration requestTimeout) {
        if (pageSize < 1 || pageSize > 100 || requestTimeout.toMillis() < 1) {
            throw new IllegalArgumentException("CRM requires a page size of 1–100 and a positive request timeout");
        }
        this.client = HttpClient.newBuilder().connectTimeout(connectTimeout).build();
        this.json = json;
        this.baseUrl = baseUrl.replaceFirst("/+$", "");
        this.pageSize = pageSize;
        this.requestTimeout = requestTimeout;
    }

    public CrmChangePage fetchCustomers(String cursor) {
        return fetch("/customer-changes", cursor);
    }

    public CrmChangePage fetchOrders(String cursor) {
        return fetch("/order-changes", cursor);
    }

    private CrmChangePage fetch(String path, String cursor) {
        String query = cursor == null ? "" : "cursor=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8) + "&";
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path + "?" + query + "limit=" + pageSize))
                .header("Accept", "application/json")
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<byte[]> response = send(request);
        switch (response.statusCode()) {
            case 200 -> {
                try {
                    var page = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                            .readTree(response.body());
                    return CrmChangePage.fromJson(page, cursor, pageSize);
                } catch (JacksonException failure) {
                    throw CrmException.invalidPage();
                }
            }
            case 429 -> throw new CrmException(HttpStatus.TOO_MANY_REQUESTS, "CRM rate limit reached",
                    response.headers().firstValue("Retry-After").orElse(null));
            case 503 -> throw new CrmException(HttpStatus.SERVICE_UNAVAILABLE, "CRM is unavailable");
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
