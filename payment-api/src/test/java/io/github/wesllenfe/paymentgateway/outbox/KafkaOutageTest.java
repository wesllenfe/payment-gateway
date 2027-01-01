package io.github.wesllenfe.paymentgateway.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.testcontainers.kafka.KafkaContainer;

@ExtendWith(OutputCaptureExtension.class)
class KafkaOutageTest extends HttpIntegrationTest {

    KafkaContainer kafka = SharedContainers.kafka();

    @Test
    void acceptsPaymentWhileKafkaIsDownAndPublishesTheEventWhenItComesBack(CapturedOutput output) throws Exception {
        TestMerchant merchant = createMerchant();
        KafkaTestSupport.pause(kafka);
        UUID paymentId;
        try {
            HttpResponse<String> response = send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
                "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"));

            assertThat(response.statusCode()).isEqualTo(201);
            assertThat(json(response).get("status").asString()).isEqualTo("PENDING");
            paymentId = UUID.fromString(json(response).get("id").asString());

            await().atMost(Duration.ofSeconds(30)).until(() -> output.getOut().contains(
                "Could not publish outbox event"));
            assertThat(isSent(paymentId)).isFalse();
        } finally {
            KafkaTestSupport.unpause(kafka);
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(isSent(paymentId)).isTrue());
        String payload = jdbc.sql("SELECT payload::text FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(String.class).single();
        List<ConsumerRecord<String, String>> records = KafkaTestSupport.readAll(kafka, Topics.PAYMENTS_CREATED,
            all -> all.stream().anyMatch(r -> r.key().equals(paymentId.toString())), Duration.ofSeconds(30));
        assertThat(records).filteredOn(r -> r.key().equals(paymentId.toString()))
            .singleElement()
            .satisfies(r -> assertThat(r.value()).isEqualTo(payload));
    }

    private boolean isSent(UUID paymentId) {
        return jdbc.sql("SELECT sent_at IS NOT NULL FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(Boolean.class).single();
    }
}
