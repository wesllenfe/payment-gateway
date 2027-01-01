package io.github.wesllenfe.paymentgateway.payment;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.risk.DeclineReason;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

class PaymentTransitionTest extends HttpIntegrationTest {

    @Autowired
    PaymentRepository payments;

    @Autowired
    TransactionTemplate transactionTemplate;

    @Test
    void refusesToChangeFinalStatusInDatabase() {
        Payment pending = insertPendingPayment();
        jdbc.sql("UPDATE payments SET status = 'APPROVED' WHERE id = :id").param("id", pending.id()).update();

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status ->
            payments.transitionFromPending(pending, PaymentStatus.DECLINED, Set.of(), now())))
            .isInstanceOf(PaymentNotPendingException.class);

        assertThat(statusOf(pending)).isEqualTo("APPROVED");
        assertThat(transitionsOf(pending)).containsExactly("null->PENDING");
    }

    @Test
    void secondConcurrentTransitionLosesAfterFirstCommits() throws Exception {
        Payment pending = insertPendingPayment();
        CountDownLatch firstUpdated = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);

        CompletableFuture<Void> first = CompletableFuture.runAsync(() ->
            transactionTemplate.executeWithoutResult(status -> {
                payments.transitionFromPending(pending, PaymentStatus.APPROVED, Set.of(), now());
                firstUpdated.countDown();
                await(releaseFirst);
            }));
        assertThat(firstUpdated.await(5, SECONDS)).isTrue();

        CompletableFuture<Void> second = CompletableFuture.runAsync(() ->
            transactionTemplate.executeWithoutResult(status ->
                payments.transitionFromPending(pending, PaymentStatus.DECLINED,
                    Set.of(DeclineReason.AMOUNT_ABOVE_LIMIT), now())));
        awaitBlockedUpdate();
        releaseFirst.countDown();

        first.get(5, SECONDS);
        assertThatThrownBy(() -> second.get(5, SECONDS)).hasCauseInstanceOf(PaymentNotPendingException.class);
        assertThat(statusOf(pending)).isEqualTo("APPROVED");
        assertThat(transitionsOf(pending)).containsExactly("null->PENDING", "PENDING->APPROVED");
    }

    private Payment insertPendingPayment() {
        TestMerchant merchant = createMerchant();
        Payment pending = Payment.pending(UUID.randomUUID(), merchant.id(), 1500, "BRL", now());
        transactionTemplate.executeWithoutResult(status -> payments.insert(pending));
        return pending;
    }

    private void awaitBlockedUpdate() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            long blocked = jdbc.sql("""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE pid <> pg_backend_pid() AND wait_event_type = 'Lock' AND query LIKE '%UPDATE payments%'
                    """)
                .query(Long.class).single();
            if (blocked > 0) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Second transition did not block on the row lock");
    }

    private String statusOf(Payment payment) {
        return jdbc.sql("SELECT status FROM payments WHERE id = :id").param("id", payment.id())
            .query(String.class).single();
    }

    private List<String> transitionsOf(Payment payment) {
        return jdbc.sql("""
                SELECT coalesce(from_status, 'null') || '->' || to_status
                FROM payment_events WHERE payment_id = :id ORDER BY id
                """)
            .param("id", payment.id()).query(String.class).list();
    }

    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, SECONDS)) {
                throw new IllegalStateException("Timed out waiting for latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
