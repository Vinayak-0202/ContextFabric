package com.contextfabric.connector.scheduling;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "contextfabric.connector.scheduling.enabled", havingValue = "true")
public class ConnectorSyncScheduler {

    private final ConnectorSyncJobRunner runner;

    public ConnectorSyncScheduler(ConnectorSyncJobRunner runner) {
        this.runner = runner;
    }

    @Scheduled(fixedDelayString = "${contextfabric.connector.scheduling.poll-delay-ms:1000}")
    public void poll() {
        runner.runOnce();
    }
}
