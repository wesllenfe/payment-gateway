package io.github.wesllenfe.paymentgateway.expiration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import javax.sql.DataSource;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.test.context.TestPropertySource;

@ExtendWith(OutputCaptureExtension.class)
@TestPropertySource(properties = "payment-gateway.expiration.scheduler-enabled=false")
class PaymentExpirationTest extends HttpIntegrationTest {

    @Autowired
    PaymentExpirer expirer;

    @Autowired
    DataSource dataSource;

    @Test
    void expiresOnlyPaymentsPendingForLongerThanTheTimeout() {
        TestMerchant merchant = createMerchant();
        UUID overdue = createPayment(merchant);
        UUID recent = createPayment(merchant);
        UUID decidedLongAgo = createPayment(merchant);
        backdate(overdue, Duration.ofMinutes(5).plusSeconds(1));
        backdate(decidedLongAgo, Duration.ofMinutes(30));
        jdbc.sql("UPDATE payments SET status = 'APPROVED' WHERE id = :id").param("id", decidedLongAgo).update();

        expirer.expireBatch();

        assertThat(status(merchant, overdue)).isEqualTo("EXPIRED");
        assertThat(status(merchant, recent)).isEqualTo("PENDING");
        assertThat(status(merchant, decidedLongAgo)).isEqualTo("APPROVED");
        assertThat(transitions(overdue)).containsExactly("null->PENDING", "PENDING->EXPIRED");
        assertThat(transitions(recent)).containsExactly("null->PENDING");
    }

    @Test
    void approvalThatArrivesAfterTheJobExpiredThePaymentIsIgnoredAndRecorded(CapturedOutput output) {
        TestMerchant merchant = createMerchant();
        UUID paymentId = createPayment(merchant);
        backdate(paymentId, Duration.ofMinutes(6));
        expirer.expireBatch();
        assertThat(status(merchant, paymentId)).isEqualTo("EXPIRED");

        UUID lateApproval = UUID.randomUUID();
        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, paymentId.toString(), """
            {"eventId":"%s","causationId":"%s","paymentId":"%s","decision":"APPROVED","reasons":[]}
            """.formatted(lateApproval, UUID.randomUUID(), paymentId).strip());

        await().atMost(Duration.ofSeconds(30)).until(() -> outcome(lateApproval) != null);
        assertThat(outcome(lateApproval)).isEqualTo("IGNORED_NOT_PENDING");
        assertThat(status(merchant, paymentId)).isEqualTo("EXPIRED");
        assertThat(transitions(paymentId)).containsExactly("null->PENDING", "PENDING->EXPIRED");
        assertThat(output.getOut()).contains("Ignoring late risk decision " + lateApproval);
    }

    @Test
    void skipsPaymentsLockedByADecisionInProgressInsteadOfWaiting() throws Exception {
        TestMerchant merchant = createMerchant();
        UUID locked = createPayment(merchant);
        backdate(locked, Duration.ofMinutes(6));

        try (Connection decision = dataSource.getConnection()) {
            decision.setAutoCommit(false);
            try (PreparedStatement lock = decision.prepareStatement("SELECT 1 FROM payments WHERE id = ? FOR UPDATE")) {
                lock.setObject(1, locked);
                lock.executeQuery();
            }
            try {
                assertTimeoutPreemptively(Duration.ofSeconds(5), () -> expirer.expireBatch());
                assertThat(status(merchant, locked)).isEqualTo("PENDING");
            } finally {
                decision.rollback();
            }
        }

        expirer.expireBatch();
        assertThat(status(merchant, locked)).isEqualTo("EXPIRED");
    }

    private void backdate(UUID paymentId, Duration age) {
        jdbc.sql("UPDATE payments SET created_at = now() - make_interval(secs => :seconds) WHERE id = :id")
            .param("seconds", age.toSeconds())
            .param("id", paymentId)
            .update();
    }

    private UUID createPayment(TestMerchant merchant) {
        return UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
    }

    private String status(TestMerchant merchant, UUID paymentId) {
        return json(get(merchant, "/payments/" + paymentId)).get("status").asString();
    }

    private String outcome(UUID eventId) {
        return jdbc.sql("SELECT outcome FROM processed_events WHERE event_id = :id")
            .param("id", eventId).query(String.class).optional().orElse(null);
    }

    private List<String> transitions(UUID paymentId) {
        return jdbc.sql("""
                SELECT coalesce(from_status, 'null') || '->' || to_status
                FROM payment_events WHERE payment_id = :id ORDER BY id
                """).param("id", paymentId).query(String.class).list();
    }
}
