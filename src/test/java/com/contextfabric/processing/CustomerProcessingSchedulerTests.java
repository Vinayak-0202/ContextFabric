package com.contextfabric.processing;

import java.time.Duration;

import com.contextfabric.PostgresTestConfiguration;
import com.contextfabric.ingestion.EventReceipt;
import com.contextfabric.ingestion.EventStatus;
import com.contextfabric.ingestion.IngestEventRequest;
import com.contextfabric.ingestion.IngestionService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = "contextfabric.processing.enabled=true")
@Import(PostgresTestConfiguration.class)
class CustomerProcessingSchedulerTests {

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private IngestionService ingestionService;

    @Autowired
    private JsonMapper jsonMapper;

    @Test
    void enabledSchedulerProjectsAnIngestedEvent() {
        try (ProcessingTestEvents events = new ProcessingTestEvents(jdbcClient)) {
            var payload = jsonMapper.createObjectNode().put("customerId", "CUS-101").put("name", "Alex")
                    .put("email", "alex@example.com").put("sourceVersion", 1);
            var request = new IngestEventRequest("EVT-001", "customer.created", payload);
            EventReceipt accepted = ingestionService.ingest(events.tenantId, events.sourceId, request).receipt();
            assertThat(accepted.status()).isEqualTo(EventStatus.RECEIVED);

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                EventReceipt current = ingestionService.get(events.tenantId, events.sourceId, accepted.id());
                assertThat(current.status()).isEqualTo(EventStatus.COMPLETED);
                assertThat(current.receivedAt()).isEqualTo(accepted.receivedAt());
                assertThat(events.customer(events.sourceId, "CUS-101").orElseThrow().lastEventId())
                        .isEqualTo(accepted.id());
            });
        }
    }
}
