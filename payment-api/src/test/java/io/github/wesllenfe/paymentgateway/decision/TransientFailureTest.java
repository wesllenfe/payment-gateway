package io.github.wesllenfe.paymentgateway.decision;

import static io.github.wesllenfe.paymentgateway.decision.DecisionTestSupport.sendDecision;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Stubber;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@TestPropertySource(properties = {
    "payment-gateway.kafka.retry.initial-interval=10ms",
    "payment-gateway.kafka.retry.max-interval=50ms"
})
class TransientFailureTest extends HttpIntegrationTest {

    private static final int FAILURES = 15;

    @MockitoSpyBean
    ProcessedEventRepository processedEvents;

    @Test
    void retriesTransientDatabaseErrorsBeyondTheDefaultAttemptLimitWithoutDeadLettering() {
        TestMerchant merchant = createMerchant();
        UUID paymentId = UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
        UUID eventId = UUID.randomUUID();
        Stubber failures = doThrow(new CannotGetJdbcConnectionException("simulated database outage"));
        for (int i = 1; i < FAILURES; i++) {
            failures = failures.doThrow(new CannotGetJdbcConnectionException("simulated database outage"));
        }
        failures.doCallRealMethod().when(processedEvents).exists(eventId);

        sendDecision(eventId, paymentId, "APPROVED", List.of());

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
            assertThat(json(get(merchant, "/payments/" + paymentId)).get("status").asString()).isEqualTo("APPROVED"));
        verify(processedEvents, atLeast(FAILURES + 1)).exists(eventId);
        assertThat(KafkaTestSupport.readAll(SharedContainers.kafka(), Topics.RISK_DECISIONS_DLT, records -> false,
            Duration.ofSeconds(3))).noneMatch(r -> paymentId.toString().equals(r.key()));
    }
}
