package io.github.wesllenfe.paymentgateway.decision;

import static io.github.wesllenfe.paymentgateway.decision.DecisionTestSupport.decisionJson;
import static io.github.wesllenfe.paymentgateway.decision.DecisionTestSupport.sendDecision;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;
import io.github.wesllenfe.paymentgateway.payment.PaymentRepository;
import io.github.wesllenfe.paymentgateway.payment.PaymentStatus;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import tools.jackson.databind.JsonNode;

@ExtendWith(OutputCaptureExtension.class)
class RiskDecisionConsumerTest extends HttpIntegrationTest {

    @Autowired
    PaymentRepository payments;

    @Test
    void appliesApprovalsAndDeclinesVisibleOnGet() {
        TestMerchant merchant = createMerchant();
        UUID approved = createPayment(merchant);
        UUID declined = createPayment(merchant);

        UUID approvalId = sendDecision(approved, "APPROVED", List.of());
        sendDecision(declined, "DECLINED", List.of("CURRENCY_NOT_SUPPORTED", "AMOUNT_ABOVE_LIMIT"));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(status(merchant, approved)).isEqualTo("APPROVED");
            assertThat(status(merchant, declined)).isEqualTo("DECLINED");
        });
        JsonNode declinedBody = json(get(merchant, "/payments/" + declined));
        assertThat(declinedBody.get("declineReasons").toString())
            .isEqualTo("[\"CURRENCY_NOT_SUPPORTED\",\"AMOUNT_ABOVE_LIMIT\"]");
        assertThat(transitions(approved)).containsExactly("null->PENDING", "PENDING->APPROVED");
        assertThat(outcomes(approved)).containsExactly(Map.entry(approvalId, "APPLIED"));
    }

    @Test
    void sameDecisionDeliveredTwiceChangesTheStatusOnlyOnce() {
        TestMerchant merchant = createMerchant();
        UUID paymentId = createPayment(merchant);
        UUID duplicated = UUID.randomUUID();

        sendDecision(duplicated, paymentId, "APPROVED", List.of());
        sendDecision(duplicated, paymentId, "APPROVED", List.of());
        UUID marker = sendDecision(paymentId, "DECLINED", List.of("CURRENCY_NOT_SUPPORTED"));

        await().atMost(Duration.ofSeconds(30)).until(() -> outcomes(paymentId).containsKey(marker));
        assertThat(outcomes(paymentId)).containsOnly(
            Map.entry(duplicated, "APPLIED"),
            Map.entry(marker, "IGNORED_NOT_PENDING"));
        assertThat(status(merchant, paymentId)).isEqualTo("APPROVED");
        assertThat(transitions(paymentId)).containsExactly("null->PENDING", "PENDING->APPROVED");
    }

    @Test
    void approvalAfterExpiredIsIgnoredAndRecorded(CapturedOutput output) {
        TestMerchant merchant = createMerchant();
        UUID paymentId = createPayment(merchant);
        payments.transitionFromPending(payments.findByIdAndMerchant(paymentId, merchant.id()).orElseThrow(),
            PaymentStatus.EXPIRED, Set.of(), Instant.now());

        UUID lateApproval = sendDecision(paymentId, "APPROVED", List.of());

        await().atMost(Duration.ofSeconds(30)).until(() -> outcomes(paymentId).containsKey(lateApproval));
        assertThat(outcomes(paymentId)).containsExactly(Map.entry(lateApproval, "IGNORED_NOT_PENDING"));
        assertThat(status(merchant, paymentId)).isEqualTo("EXPIRED");
        assertThat(transitions(paymentId)).containsExactly("null->PENDING", "PENDING->EXPIRED");
        assertThat(output.getOut()).contains("Ignoring late risk decision " + lateApproval);
    }

    @Test
    void invalidMessagesGoToTheDeadLetterTopicAndTheNextOneIsProcessed() {
        TestMerchant merchant = createMerchant();
        UUID paymentId = createPayment(merchant);
        String key = paymentId.toString();
        String notJson = "{not json " + UUID.randomUUID();
        String unknownDecision = decisionJson(UUID.randomUUID(), paymentId, "MAYBE", List.of());
        String approvedWithReasons = decisionJson(UUID.randomUUID(), paymentId, "APPROVED",
            List.of("CURRENCY_NOT_SUPPORTED"));
        String unknownPayment = decisionJson(UUID.randomUUID(), paymentId, "APPROVED", List.of())
            .replace("\"paymentId\":\"" + paymentId, "\"paymentId\":\"" + UUID.randomUUID());

        for (String invalid : List.of(notJson, unknownDecision, approvedWithReasons, unknownPayment)) {
            KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, key, invalid);
        }
        UUID unknownPaymentId = UUID.randomUUID();
        String decisionForUnknownPayment = decisionJson(UUID.randomUUID(), unknownPaymentId, "APPROVED", List.of());
        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, unknownPaymentId.toString(),
            decisionForUnknownPayment);
        UUID valid = sendDecision(paymentId, "APPROVED", List.of());

        await().atMost(Duration.ofSeconds(30)).until(() -> outcomes(paymentId).containsKey(valid));
        assertThat(status(merchant, paymentId)).isEqualTo("APPROVED");
        List<ConsumerRecord<String, String>> dead = KafkaTestSupport.readAll(SharedContainers.kafka(),
            Topics.RISK_DECISIONS_DLT, records -> values(records, key).size() >= 4
                && !values(records, unknownPaymentId.toString()).isEmpty(), Duration.ofSeconds(30));
        assertThat(values(dead, key)).containsExactly(notJson, unknownDecision, approvedWithReasons, unknownPayment);
        assertThat(values(dead, unknownPaymentId.toString())).containsExactly(decisionForUnknownPayment);
    }

    private static List<String> values(List<ConsumerRecord<String, String>> records, String key) {
        return records.stream().filter(r -> key.equals(r.key())).map(ConsumerRecord::value).toList();
    }

    private UUID createPayment(TestMerchant merchant) {
        return UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
    }

    private String status(TestMerchant merchant, UUID paymentId) {
        return json(get(merchant, "/payments/" + paymentId)).get("status").asString();
    }

    private List<String> transitions(UUID paymentId) {
        return jdbc.sql("""
                SELECT coalesce(from_status, 'null') || '->' || to_status
                FROM payment_events WHERE payment_id = :id ORDER BY id
                """).param("id", paymentId).query(String.class).list();
    }

    private Map<UUID, String> outcomes(UUID paymentId) {
        return jdbc.sql("SELECT event_id, outcome FROM processed_events WHERE payment_id = :id")
            .param("id", paymentId)
            .query((rs, n) -> Map.entry(rs.getObject("event_id", UUID.class), rs.getString("outcome")))
            .list().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}
