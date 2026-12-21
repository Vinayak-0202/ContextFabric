package com.contextfabric.connector.stream;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
public class ConnectorStreamRegistry {

    private final Map<String, ConnectorStreamHandler> handlers;
    private final List<String> supportedStreams;

    public ConnectorStreamRegistry(List<ConnectorStreamHandler> streams) {
        var registered = new HashMap<String, ConnectorStreamHandler>();
        for (var stream : streams) {
            String name = stream.streamName();
            if (registered.putIfAbsent(name, stream) != null) {
                throw new IllegalStateException("Duplicate connector stream: " + name);
            }
        }
        if (registered.isEmpty()) {
            throw new IllegalStateException("At least one connector stream is required");
        }
        handlers = Map.copyOf(registered);
        supportedStreams = handlers.keySet().stream().sorted().toList();
    }

    public ConnectorStreamHandler resolve(String streamName) {
        var handler = handlers.get(streamName);
        if (handler == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unsupported connector stream");
        }
        return handler;
    }

    public List<String> supportedStreams() {
        return supportedStreams;
    }
}
