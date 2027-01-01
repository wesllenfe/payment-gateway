package io.github.wesllenfe.paymentgateway.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.PrometheusScrape;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.junit.jupiter.api.Test;

class MetricsTest extends HttpIntegrationTest {

    @Test
    void exposesHttpPoolAndKafkaClientMetrics() {
        TestMerchant merchant = createMerchant();
        send(createPaymentRequest(merchant, UUID.randomUUID().toString(), "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"));

        PrometheusScrape scrape = scrape();

        assertThat(scrape.value("http_server_requests_seconds_bucket",
            Map.of("uri", "/payments", "method", "POST", "status", "201"))).isPresent();
        assertThat(scrape.has("hikaricp_connections_active")).isTrue();
        assertThat(scrape.has("hikaricp_connections_pending")).isTrue();
        assertThat(scrape.has("payments_outbox_pending")).isTrue();
        assertThat(scrape.has("payments_outbox_oldest_pending_age_seconds")).isTrue();
        assertThat(scrape.has("payments_expired_total")).isTrue();
    }

    @Test
    void recordsDecisionLatencyOutcomesAndDeadLetters() {
        TestMerchant merchant = createMerchant();
        UUID paymentId = UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
        PrometheusScrape before = scrape();
        Map<String, String> approved = Map.of("status", "APPROVED");
        Map<String, String> applied = Map.of("outcome", "APPLIED");
        Map<String, String> duplicate = Map.of("outcome", "DUPLICATE");
        Map<String, String> deadLetters = Map.of("topic", Topics.RISK_DECISIONS);

        String decision = """
            {"eventId":"%s","causationId":"%s","paymentId":"%s","decision":"APPROVED","reasons":[]}
            """.formatted(UUID.randomUUID(), UUID.randomUUID(), paymentId).strip();
        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, paymentId.toString(), decision);
        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, paymentId.toString(), decision);
        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, paymentId.toString(), "{not json");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            PrometheusScrape after = scrape();
            assertThat(after.valueOrZero("payments_decision_latency_seconds_count", approved))
                .isEqualTo(before.valueOrZero("payments_decision_latency_seconds_count", approved) + 1);
            assertThat(after.valueOrZero("payments_decisions_total", applied))
                .isEqualTo(before.valueOrZero("payments_decisions_total", applied) + 1);
            assertThat(after.valueOrZero("payments_decisions_total", duplicate))
                .isEqualTo(before.valueOrZero("payments_decisions_total", duplicate) + 1);
            assertThat(after.valueOrZero("kafka_dead_letters_total", deadLetters))
                .isEqualTo(before.valueOrZero("kafka_dead_letters_total", deadLetters) + 1);
        });
        assertThat(scrape().value("payments_decision_latency_seconds_bucket", approved)).isPresent();
    }

    private PrometheusScrape scrape() {
        var response = send(request("/actuator/prometheus").GET().build());
        assertThat(response.statusCode()).isEqualTo(200);
        return new PrometheusScrape(response.body());
    }
}
