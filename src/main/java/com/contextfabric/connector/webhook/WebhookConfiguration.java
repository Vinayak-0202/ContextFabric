package com.contextfabric.connector.webhook;

import java.time.Clock;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(WebhookSecretProvider.class)
class WebhookConfiguration {

    @Bean
    Clock webhookClock() {
        return Clock.systemUTC();
    }
}
