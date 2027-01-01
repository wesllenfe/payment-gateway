package io.github.wesllenfe.riskservice.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.riskservice.KafkaTestContainer;
import io.github.wesllenfe.riskservice.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@ContextConfiguration(initializers = KafkaTestContainer.class)
class PaymentCreatedListenerTest {

    @Autowired
    JsonMapper jsonMapper;

    @Test
    void approvesAndPublishesADecisionWhoseIdIsDerivedFromTheSourceEvent() {
        UUID eventId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();

        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(),
            paymentCreated(eventId, paymentId, 1500, "BRL"));

        JsonNode decision = json(singleDecisionFor(paymentId));
        assertThat(decision.get("decision").asString()).isEqualTo("APPROVED");
        assertThat(decision.get("reasons").isEmpty()).isTrue();
        assertThat(decision.get("causationId").asString()).isEqualTo(eventId.toString());
        assertThat(decision.get("eventId").asString()).isEqualTo(
            UUID.nameUUIDFromBytes(("risk-decision:" + eventId).getBytes(StandardCharsets.UTF_8)).toString());
    }

    @Test
    void declinesWithTheReasonsOfTheRules() {
        UUID usd = UUID.randomUUID();
        UUID aboveLimit = UUID.randomUUID();

        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, usd.toString(),
            paymentCreated(UUID.randomUUID(), usd, 1500, "USD"));
        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, aboveLimit.toString(),
            paymentCreated(UUID.randomUUID(), aboveLimit, 500_001, "BRL"));

        JsonNode usdDecision = json(singleDecisionFor(usd));
        assertThat(usdDecision.get("decision").asString()).isEqualTo("DECLINED");
        assertThat(usdDecision.get("reasons").get(0).asString()).isEqualTo("CURRENCY_NOT_SUPPORTED");
        JsonNode limitDecision = json(singleDecisionFor(aboveLimit));
        assertThat(limitDecision.get("decision").asString()).isEqualTo("DECLINED");
        assertThat(limitDecision.get("reasons").get(0).asString()).isEqualTo("AMOUNT_ABOVE_LIMIT");
    }

    @Test
    void reprocessingTheSameEventPublishesAnIdenticalDecision() {
        UUID eventId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        String event = paymentCreated(eventId, paymentId, 1500, "BRL");

        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), event);
        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), event);

        List<ConsumerRecord<String, String>> decisions = KafkaTestContainer.readUntil(Topics.RISK_DECISIONS,
            records -> keyed(records, paymentId).size() >= 2);
        assertThat(keyed(decisions, paymentId)).hasSize(2)
            .extracting(ConsumerRecord::value)
            .containsOnly(keyed(decisions, paymentId).getFirst().value());
    }

    @Test
    void sendsInvalidMessagesToTheDeadLetterTopicAndKeepsProcessingTheNextOnes() {
        UUID paymentId = UUID.randomUUID();
        String notJson = "{not json " + UUID.randomUUID();
        String missingFields = "{\"eventId\": \"" + UUID.randomUUID() + "\", \"paymentId\": \"" + paymentId + "\"}";
        String wrongKey = paymentCreated(UUID.randomUUID(), UUID.randomUUID(), 1500, "BRL");

        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), notJson);
        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), missingFields);
        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), wrongKey);
        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(),
            paymentCreated(UUID.randomUUID(), paymentId, 1500, "BRL"));

        assertThat(json(singleDecisionFor(paymentId)).get("decision").asString()).isEqualTo("APPROVED");
        List<ConsumerRecord<String, String>> dead = KafkaTestContainer.readUntil(Topics.PAYMENTS_CREATED_DLT,
            records -> keyed(records, paymentId).size() >= 3);
        assertThat(keyed(dead, paymentId)).extracting(ConsumerRecord::value)
            .containsExactly(notJson, missingFields, wrongKey);
    }

    private String singleDecisionFor(UUID paymentId) {
        List<ConsumerRecord<String, String>> records = KafkaTestContainer.readUntil(Topics.RISK_DECISIONS,
            all -> !keyed(all, paymentId).isEmpty());
        assertThat(keyed(records, paymentId)).hasSize(1);
        return keyed(records, paymentId).getFirst().value();
    }

    private static List<ConsumerRecord<String, String>> keyed(List<ConsumerRecord<String, String>> records,
                                                             UUID paymentId) {
        return records.stream().filter(r -> paymentId.toString().equals(r.key())).toList();
    }

    private JsonNode json(String value) {
        return jsonMapper.readTree(value);
    }

    private static String paymentCreated(UUID eventId, UUID paymentId, long amount, String currency) {
        return """
            {"eventId":"%s","paymentId":"%s","amountInCents":%d,"currency":"%s","createdAt":"2027-01-01T15:00:00Z"}
            """.formatted(eventId, paymentId, amount, currency).strip();
    }
}
