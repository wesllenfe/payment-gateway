package io.github.wesllenfe.riskservice.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import io.github.wesllenfe.riskservice.KafkaTestContainer;
import io.github.wesllenfe.riskservice.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;

@SpringBootTest
@ContextConfiguration(initializers = KafkaTestContainer.class)
class RiskTracePropagationTest {

    @Test
    void decisionCarriesTheTraceOfThePaymentCreatedMessage() {
        String traceId = randomHex(16);
        UUID paymentId = UUID.randomUUID();

        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), """
            {"eventId":"%s","paymentId":"%s","amountInCents":1500,"currency":"BRL","createdAt":"2027-01-01T15:00:00Z"}
            """.formatted(UUID.randomUUID(), paymentId).strip(),
            Map.of("traceparent", "00-" + traceId + "-" + randomHex(8) + "-01"));

        List<ConsumerRecord<String, String>> decisions = KafkaTestContainer.readUntil(Topics.RISK_DECISIONS,
            records -> records.stream().anyMatch(r -> paymentId.toString().equals(r.key())));
        assertThat(decisions).filteredOn(r -> paymentId.toString().equals(r.key())).singleElement()
            .satisfies(r -> assertThat(new String(r.headers().lastHeader("traceparent").value(), StandardCharsets.UTF_8))
                .startsWith("00-" + traceId + "-"));
    }

    private static String randomHex(int bytes) {
        byte[] value = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(value);
        return HexFormat.of().formatHex(value);
    }
}
