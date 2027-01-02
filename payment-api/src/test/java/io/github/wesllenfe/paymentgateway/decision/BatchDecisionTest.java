package io.github.wesllenfe.paymentgateway.decision;

import static io.github.wesllenfe.paymentgateway.decision.DecisionTestSupport.decisionJson;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doThrow;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.PrometheusScrape;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;
import io.github.wesllenfe.paymentgateway.payment.PaymentRepository;
import io.github.wesllenfe.paymentgateway.payment.PaymentStatus;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@ExtendWith(OutputCaptureExtension.class)
@TestPropertySource(properties = {
    "payment-gateway.kafka.decisions.batch-size=100",
    "payment-gateway.kafka.retry.initial-interval=10ms",
    "payment-gateway.kafka.retry.max-interval=50ms"
})
class BatchDecisionTest extends HttpIntegrationTest {

    private static final int PARTITIONS = 3;
    private static final int TARGET_PARTITION = 0;

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    @Autowired
    PaymentRepository payments;

    @MockitoSpyBean
    ProcessedEventRepository processedEvents;

    @ParameterizedTest
    @ValueSource(ints = {0, 5, 10})
    void invalidMessageIsDeadLetteredWithoutUndoingOrBlockingTheValidOnes(int invalidPosition, CapturedOutput output) {
        TestMerchant merchant = createMerchant();
        List<UUID> paymentIds = paymentsInOnePartition(merchant, 10);
        List<Map.Entry<String, String>> messages = approvals(paymentIds);
        String invalid = "{not json " + UUID.randomUUID();
        messages.add(invalidPosition, Map.entry(paymentIds.get(0).toString(), invalid));
        PrometheusScrape before = scrape();

        deliverAsOneBatch(messages);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(paymentIds)
            .allSatisfy(id -> assertThat(status(merchant, id)).isEqualTo("APPROVED")));
        assertThat(deadLettered(invalid)).hasSize(1);
        assertThat(output).contains("processing them one by one");
        assertThat(processedOutcomes(paymentIds)).hasSize(10).allMatch("APPLIED"::equals);
        assertAppliedExactly(before, 10, 10);
        assertThat(scrape().valueOrZero("payments_decisions_per_commit_max", Map.of())).isGreaterThanOrEqualTo(2);
    }

    @Test
    void repeatedEventInsideOneBatchChangesTheStatusOnce() {
        TestMerchant merchant = createMerchant();
        List<UUID> paymentIds = paymentsInOnePartition(merchant, 3);
        UUID repeated = UUID.randomUUID();
        String repeatedDecision = decisionJson(repeated, paymentIds.get(0), "APPROVED", List.of());
        List<Map.Entry<String, String>> messages = new ArrayList<>(List.of(
            Map.entry(paymentIds.get(0).toString(), repeatedDecision),
            Map.entry(paymentIds.get(1).toString(), decisionJson(UUID.randomUUID(), paymentIds.get(1), "APPROVED", List.of())),
            Map.entry(paymentIds.get(0).toString(), repeatedDecision),
            Map.entry(paymentIds.get(2).toString(), decisionJson(UUID.randomUUID(), paymentIds.get(2), "APPROVED", List.of()))));
        PrometheusScrape before = scrape();

        deliverAsOneBatch(messages);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(processedOutcomes(paymentIds)).hasSize(3));
        assertThat(processedOutcomes(List.of(paymentIds.get(0)))).containsExactly("APPLIED");
        assertThat(transitions(paymentIds.get(0))).containsExactly("null->PENDING", "PENDING->APPROVED");
        assertAppliedExactly(before, 3, 4);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(
            scrape().valueOrZero("payments_decisions_total", Map.of("outcome", "DUPLICATE")))
            .isEqualTo(before.valueOrZero("payments_decisions_total", Map.of("outcome", "DUPLICATE")) + 1));
    }

    @Test
    void decisionForAnExpiredPaymentInsideABatchIsIgnoredAndTheOthersApplied() {
        TestMerchant merchant = createMerchant();
        List<UUID> paymentIds = paymentsInOnePartition(merchant, 3);
        UUID expired = paymentIds.get(1);
        payments.transitionFromPending(payments.findByIdAndMerchant(expired, merchant.id()).orElseThrow(),
            PaymentStatus.EXPIRED, Set.of(), Instant.now());

        deliverAsOneBatch(approvals(paymentIds));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(processedOutcomes(paymentIds)).hasSize(3));
        assertThat(status(merchant, expired)).isEqualTo("EXPIRED");
        assertThat(processedOutcomes(List.of(expired))).containsExactly("IGNORED_NOT_PENDING");
        assertThat(status(merchant, paymentIds.get(0))).isEqualTo("APPROVED");
        assertThat(status(merchant, paymentIds.get(2))).isEqualTo("APPROVED");
    }

    @Test
    void databaseFailureInTheMiddleRollsBackTheBatchAndEverythingIsReprocessedOnce(CapturedOutput output) {
        TestMerchant merchant = createMerchant();
        List<UUID> paymentIds = paymentsInOnePartition(merchant, 10);
        List<UUID> eventIds = new ArrayList<>();
        List<Map.Entry<String, String>> messages = new ArrayList<>();
        for (UUID paymentId : paymentIds) {
            UUID eventId = UUID.randomUUID();
            eventIds.add(eventId);
            messages.add(Map.entry(paymentId.toString(), decisionJson(eventId, paymentId, "APPROVED", List.of())));
        }
        doThrow(new CannotGetJdbcConnectionException("simulated database outage"))
            .doThrow(new CannotGetJdbcConnectionException("simulated database outage"))
            .doThrow(new CannotGetJdbcConnectionException("simulated database outage"))
            .doCallRealMethod()
            .when(processedEvents).exists(eventIds.get(5));
        PrometheusScrape before = scrape();

        deliverAsOneBatch(messages);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(paymentIds)
            .allSatisfy(id -> assertThat(status(merchant, id)).isEqualTo("APPROVED")));
        assertThat(output).contains("processing them one by one");
        assertThat(processedOutcomes(paymentIds)).hasSize(10).allMatch("APPLIED"::equals);
        assertThat(paymentIds).allSatisfy(id ->
            assertThat(transitions(id)).containsExactly("null->PENDING", "PENDING->APPROVED"));
        assertAppliedExactly(before, 10, 10);
        assertThat(KafkaTestSupport.readAll(SharedContainers.kafka(), Topics.RISK_DECISIONS_DLT, records -> false,
            Duration.ofSeconds(3))).noneMatch(r -> paymentIds.contains(UUID.fromString(r.key())));
    }

    private List<UUID> paymentsInOnePartition(TestMerchant merchant, int count) {
        List<UUID> ids = new ArrayList<>();
        while (ids.size() < count) {
            UUID id = UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
                "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
            byte[] key = id.toString().getBytes(StandardCharsets.UTF_8);
            if (Utils.toPositive(Utils.murmur2(key)) % PARTITIONS == TARGET_PARTITION) {
                ids.add(id);
            }
        }
        return ids;
    }

    private static List<Map.Entry<String, String>> approvals(List<UUID> paymentIds) {
        List<Map.Entry<String, String>> messages = new ArrayList<>();
        for (UUID paymentId : paymentIds) {
            messages.add(Map.entry(paymentId.toString(), decisionJson(UUID.randomUUID(), paymentId, "APPROVED", List.of())));
        }
        return messages;
    }

    private void deliverAsOneBatch(List<Map.Entry<String, String>> messages) {
        MessageListenerContainer container = listeners.getListenerContainers().stream()
            .filter(c -> c.getContainerProperties().getTopics() != null
                && List.of(c.getContainerProperties().getTopics()).contains(Topics.RISK_DECISIONS))
            .findFirst().orElseThrow();
        container.stop();
        KafkaTestSupport.sendAll(SharedContainers.kafka(), Topics.RISK_DECISIONS, messages);
        container.start();
    }

    private void assertAppliedExactly(PrometheusScrape before, int applied, int consumed) {
        Map<String, String> appliedOutcome = Map.of("outcome", "APPLIED");
        Map<String, String> approved = Map.of("status", "APPROVED");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            PrometheusScrape after = scrape();
            assertThat(after.valueOrZero("payments_decisions_total", Map.of()))
                .isEqualTo(before.valueOrZero("payments_decisions_total", Map.of()) + consumed);
            assertThat(after.valueOrZero("payments_decisions_per_commit_sum", Map.of()))
                .isEqualTo(before.valueOrZero("payments_decisions_per_commit_sum", Map.of()) + consumed);
            assertThat(after.valueOrZero("payments_decisions_total", appliedOutcome))
                .isEqualTo(before.valueOrZero("payments_decisions_total", appliedOutcome) + applied);
            assertThat(after.valueOrZero("payments_decision_latency_seconds_count", approved))
                .isEqualTo(before.valueOrZero("payments_decision_latency_seconds_count", approved) + applied);
        });
    }

    private List<ConsumerRecord<String, String>> deadLettered(String value) {
        return KafkaTestSupport.readAll(SharedContainers.kafka(), Topics.RISK_DECISIONS_DLT,
                records -> records.stream().anyMatch(r -> value.equals(r.value())), Duration.ofSeconds(30))
            .stream().filter(r -> value.equals(r.value())).toList();
    }

    private List<String> processedOutcomes(List<UUID> paymentIds) {
        return jdbc.sql("SELECT outcome FROM processed_events WHERE payment_id IN (:ids)")
            .param("ids", paymentIds).query(String.class).list();
    }

    private List<String> transitions(UUID paymentId) {
        return jdbc.sql("""
                SELECT coalesce(from_status, 'null') || '->' || to_status
                FROM payment_events WHERE payment_id = :id ORDER BY id
                """).param("id", paymentId).query(String.class).list();
    }

    private String status(TestMerchant merchant, UUID paymentId) {
        return json(get(merchant, "/payments/" + paymentId)).get("status").asString();
    }

    private PrometheusScrape scrape() {
        return new PrometheusScrape(send(request("/actuator/prometheus").GET().build()).body());
    }
}
