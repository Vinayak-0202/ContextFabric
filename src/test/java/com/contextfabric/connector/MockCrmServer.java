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
    static final String ORDER_PATH = "/mock-crm/order-changes";
    private static final List<String> ORDER_CURSORS = List.of("order-cursor-000", "order-cursor-001", "order-cursor-002");
    private static final List<String> ORDER_CHANGES = List.of(
            """
            {"changeId":"ORDER-EVT-101","eventType":"order.created","orderId":"ORD-501","customerId":"CUS-101",
             "amountMinor":149900,"currency":"INR","status":"CREATED","sourceVersion":1}
            """,
            """
            {"changeId":"ORDER-EVT-102","eventType":"order.updated","orderId":"ORD-501","customerId":"CUS-101",
             "amountMinor":149900,"currency":"INR","status":"PAID","sourceVersion":2}
            """);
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
        String orderMode = args.length > 2 ? args[2] : "normal";
        var modes = List.of("normal", "429", "503", "slow", "invalid-json", "empty");
        if (!modes.contains(mode) || !modes.contains(orderMode)) {
            throw new IllegalArgumentException("Choose normal, 429, 503, slow, invalid-json, or empty");
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext(PATH, exchange -> handle(exchange, mode));
        server.createContext(ORDER_PATH, exchange -> handle(exchange, orderMode));
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        System.out.println("Mock CRM (" + mode + ") at http://127.0.0.1:" + server.getAddress().getPort() + PATH);
        System.out.println("Orders (" + orderMode + ") at http://127.0.0.1:" + server.getAddress().getPort() + ORDER_PATH);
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
        boolean orders = ORDER_PATH.equals(exchange.getRequestURI().getPath());
        var cursors = orders ? ORDER_CURSORS : CURSORS;
        var changes = orders ? ORDER_CHANGES : CHANGES;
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
                        case "cursor" -> start = cursors.indexOf(value);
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

        // Simulate the payment becoming available on the next poll, after creation.
        int available = orders ? Math.min(start + 1, changes.size()) : changes.size();
        int end = empty ? start : Math.min(start + limit, available);
        String items = String.join(",", changes.subList(start, end));
        respond(exchange, 200, """
                {"items":[%s],"nextCursor":"%s","hasMore":%s}
                """.formatted(items, cursors.get(end), !empty && end < available));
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
