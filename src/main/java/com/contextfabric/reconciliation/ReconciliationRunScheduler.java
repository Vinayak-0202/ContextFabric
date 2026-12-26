package com.contextfabric.reconciliation;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "contextfabric.reconciliation.scheduling.enabled", havingValue = "true")
class ReconciliationRunScheduler {

    private final ReconciliationRunJobRunner runner;

    ReconciliationRunScheduler(ReconciliationRunJobRunner runner) {
        this.runner = runner;
    }

    // Leave Boot's default scheduler available for ingestion and connector sync.
    @Bean(defaultCandidate = false)
    ThreadPoolTaskScheduler reconciliationScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("reconciliation-");
        return scheduler;
    }

    @Scheduled(scheduler = "reconciliationScheduler",
            fixedDelayString = "${contextfabric.reconciliation.scheduling.poll-delay-ms}")
    void poll() {
        runner.runOnce();
    }
}
