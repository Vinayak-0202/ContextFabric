package com.contextfabric.connector;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/** Standalone synthetic provider. Launch with Java 21 in source-file mode. */
public class MockCrmServer {

    static final String PATH = "/mock-crm/customer-changes";
    private static final List<String> CURSORS = List.of("cursor-000", "cursor-001", "cursor-002", "cursor-003");
    private static final List<String> CHANGES = List.of(
            """
            {"changeId":"CRM-EVT-101","eventType":"customer.created","customerId":"CUS-101",
             "name":"Alex Johnson","email":"alex@example.com","sourceVersion":1}
            """,
            """
            {"changeId":"CRM-EVT-102","eventType":"customer.created","customerId":"CUS-102",
             "name":"Sam","email":"sam@example.com","sourceVersion":1}
            """,
            """
            {"changeId":"CRM-EVT-103","eventType":"customer.updated","customerId":"CUS-101",
             "name":"Alex Johnson","email":"alex.new@example.com","sourceVersion":2}
            """);

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9090;
        String mode = args.length > 1 ? args[1] : "normal";
        if (!List.of("normal", "429", "503", "slow", "invalid-json", "empty").contains(mode)) {
            throw new IllegalArgumentException("Choose normal, 429, 503, slow, invalid-json, or empty");
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext(PATH, exchange -> handle(exchange, mode));
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        System.out.println("Mock CRM (" + mode + ") at http://127.0.0.1:" + server.getAddress().getPort() + PATH);
    }

    static void handle(HttpExchange exchange, String mode) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            respond(exchange, 405, "{}");
            return;
        }
        switch (mode) {
            case "429" -> respond(exchange, 429, "{}");
            case "503" -> respond(exchange, 503, "{}");
            case "invalid-json" -> respond(exchange, 200, "{\"items\":");
            case "slow" -> {
                try {
                    Thread.sleep(10_000);
                    sendPage(exchange, false);
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    exchange.close();
                }
            }
            default -> sendPage(exchange, "empty".equals(mode));
        }
    }

    private static void sendPage(HttpExchange exchange, boolean empty) throws IOException {
        int start = 0;
        int limit = 2;
        String query = exchange.getRequestURI().getRawQuery();
        try {
            if (query != null) {
                for (String part : query.split("&")) {
                    String[] parameter = part.split("=", 2);
                    if (parameter.length != 2) {
                        throw new IllegalArgumentException();
                    }
                    String value = URLDecoder.decode(parameter[1], StandardCharsets.UTF_8);
                    switch (parameter[0]) {
                        case "cursor" -> start = CURSORS.indexOf(value);
                        case "limit" -> limit = Integer.parseInt(value);
                        default -> throw new IllegalArgumentException();
                    }
                }
            }
            if (start < 0 || limit <= 0 || limit > 100) {
                throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException failure) {
            respond(exchange, 400, "{\"error\":\"Invalid cursor or limit\"}");
            return;
        }

        int end = empty ? start : Math.min(start + limit, CHANGES.size());
        String items = String.join(",", CHANGES.subList(start, end));
        respond(exchange, 200, """
                {"items":[%s],"nextCursor":"%s","hasMore":%s}
                """.formatted(items, CURSORS.get(end), !empty && end < CHANGES.size()));
    }

    static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        try (exchange) {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }
}
