package com.contextfabric.connector.connection;

import java.util.List;
import java.util.UUID;

import com.contextfabric.connector.provider.ProviderAccountDirectory;
import com.contextfabric.connector.stream.ConnectorStreamRegistry;
import com.contextfabric.source.RegisterSourceRequest;
import com.contextfabric.source.Source;
import com.contextfabric.source.SourceNotFoundException;
import com.contextfabric.source.SourceRepository;
import com.contextfabric.source.SourceStatus;
import com.contextfabric.source.SourceType;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
@EnableConfigurationProperties(ProviderAccountDirectory.class)
public class SourceConnectionService {

    private final SourceRepository sources;
    private final SourceConnectionRepository connections;
    private final ProviderAccountDirectory directory;
    private final ConnectorStreamRegistry streams;

    public SourceConnectionService(SourceRepository sources, SourceConnectionRepository connections,
                                   ProviderAccountDirectory directory, ConnectorStreamRegistry streams) {
        this.sources = sources;
        this.connections = connections;
        this.directory = directory;
        this.streams = streams;
    }

    public ConnectionContext approve(Source source, RegisterSourceRequest.Connection request) {
        requireRest(source);
        var grant = directory.require(source.tenantId(), request.providerCode(), request.accountId());
        return new ConnectionContext(source.tenantId(), source.id(), request.providerCode(),
                request.accountId(), grant.credentialRef());
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void bind(ConnectionContext context) {
        if (!connections.insert(context)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Provider account already connected");
        }
    }

    public record AuthorizedConnection(ConnectionContext context, List<String> supportedStreams) {}

    public AuthorizedConnection resolve(String tenantId, UUID sourceId) {
        var source = sources.findByTenantIdAndId(tenantId, sourceId).orElseThrow(SourceNotFoundException::new);
        requireRest(source);
        var context = connections.find(tenantId, sourceId).orElseThrow(() ->
                new ConnectorAccessException(HttpStatus.CONFLICT, "CONNECTION_REQUIRED",
                        "REST source has no provider connection"));
        var grant = directory.require(tenantId, context.providerCode(), context.providerAccountId());
        if (!context.credentialRef().equals(grant.credentialRef())) {
            throw ConnectorAccessException.denied();
        }
        return new AuthorizedConnection(context, streams.supportedStreams(context.providerCode(), grant.streams()));
    }

    private void requireRest(Source source) {
        if (source.type() != SourceType.REST || source.status() != SourceStatus.REGISTERED) {
            throw new ConnectorAccessException(HttpStatus.BAD_REQUEST, "INVALID_SOURCE",
                    "A provider connection requires a registered REST source");
        }
    }
}
