package com.contextfabric.connector.stream;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.contextfabric.connector.connection.ConnectorAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class ConnectorStreamRegistry {

    private record Key(String providerCode, String streamName) {}

    private final Map<Key, ConnectorStreamHandler> handlers;
    private final List<String> supportedStreams;

    public ConnectorStreamRegistry(List<ConnectorStreamHandler> streams) {
        var registered = new HashMap<Key, ConnectorStreamHandler>();
        for (var stream : streams) {
            var key = new Key(stream.providerCode(), stream.streamName());
            if (registered.putIfAbsent(key, stream) != null) {
                throw new IllegalStateException("Duplicate connector stream: " + key);
            }
        }
        if (registered.isEmpty()) {
            throw new IllegalStateException("At least one connector stream is required");
        }
        handlers = Map.copyOf(registered);
        supportedStreams = handlers.keySet().stream().map(Key::streamName).distinct().sorted().toList();
    }

    public ConnectorStreamHandler resolve(String providerCode, String streamName) {
        var handler = handlers.get(new Key(providerCode, streamName));
        if (handler == null) {
            throw new ConnectorAccessException(HttpStatus.BAD_REQUEST, "UNSUPPORTED_STREAM", "Unsupported connector stream");
        }
        return handler;
    }

    public List<String> supportedStreams(String providerCode, Set<String> authorized) {
        return supportedStreams.stream().filter(authorized::contains)
                .filter(name -> handlers.containsKey(new Key(providerCode, name))).toList();
    }

    public List<String> registeredStreamNames() {
        return supportedStreams;
    }
}
