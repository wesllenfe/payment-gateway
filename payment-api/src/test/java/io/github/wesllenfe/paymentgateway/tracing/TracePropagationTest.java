package io.github.wesllenfe.paymentgateway.tracing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

@Import(TracePropagationTest.InMemorySpans.class)
class TracePropagationTest extends HttpIntegrationTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class InMemorySpans {

        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @Autowired
    InMemorySpanExporter spans;

    @Test
    void traceContinuesFromTheRequestThroughTheOutboxIntoKafka() {
        String traceId = randomHex(16);
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(request("/payments")
            .header("Authorization", "Bearer " + merchant.apiKey())
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .header("Content-Type", "application/json")
            .header("traceparent", "00-" + traceId + "-" + randomHex(8) + "-01")
            .POST(java.net.http.HttpRequest.BodyPublishers.ofString("{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))
            .build());
        String paymentId = json(response).get("id").asString();

        assertThat(jdbc.sql("SELECT trace_parent FROM outbox_events WHERE aggregate_id = CAST(:id AS uuid)")
            .param("id", paymentId).query(String.class).single()).startsWith("00-" + traceId + "-");
        List<ConsumerRecord<String, String>> records = KafkaTestSupport.readAll(SharedContainers.kafka(),
            Topics.PAYMENTS_CREATED, all -> all.stream().anyMatch(r -> paymentId.equals(r.key())), Duration.ofSeconds(30));
        assertThat(records).filteredOn(r -> paymentId.equals(r.key())).isNotEmpty()
            .allSatisfy(r -> assertThat(KafkaTestSupport.header(r, "traceparent")).startsWith("00-" + traceId + "-"));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(spansOf(traceId))
            .extracting(SpanData::getKind)
            .contains(SpanKind.SERVER, SpanKind.PRODUCER));
        assertThat(spansOf(traceId)).extracting(SpanData::getName).contains("outbox publish");
    }

    @Test
    void decisionConsumerContinuesTheTraceOfTheMessage() {
        TestMerchant merchant = createMerchant();
        UUID paymentId = UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
        String traceId = randomHex(16);

        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, paymentId.toString(), """
            {"eventId":"%s","causationId":"%s","paymentId":"%s","decision":"APPROVED","reasons":[]}
            """.formatted(UUID.randomUUID(), UUID.randomUUID(), paymentId).strip(),
            Map.of("traceparent", "00-" + traceId + "-" + randomHex(8) + "-01"));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(spansOf(traceId))
            .extracting(SpanData::getKind)
            .contains(SpanKind.CONSUMER));
    }

    private List<SpanData> spansOf(String traceId) {
        return spans.getFinishedSpanItems().stream().filter(span -> span.getTraceId().equals(traceId)).toList();
    }

    private static String randomHex(int bytes) {
        byte[] value = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(value);
        return HexFormat.of().formatHex(value);
    }
}
