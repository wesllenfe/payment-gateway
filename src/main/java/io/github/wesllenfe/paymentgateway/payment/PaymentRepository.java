package io.github.wesllenfe.paymentgateway.payment;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.risk.DeclineReason;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class PaymentRepository {

    private final JdbcClient jdbc;

    public PaymentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(Payment payment) {
        jdbc.sql("""
                INSERT INTO payments (id, merchant_id, amount_in_cents, currency, status, decline_reasons,
                                      created_at, updated_at)
                VALUES (:id, :merchantId, :amount, :currency, :status, :reasons, :createdAt, :updatedAt)
                """)
            .param("id", payment.id())
            .param("merchantId", payment.merchantId())
            .param("amount", payment.amountInCents())
            .param("currency", payment.currency())
            .param("status", payment.status().name())
            .param("reasons", payment.declineReasons().stream().map(DeclineReason::name).sorted().toArray(String[]::new))
            .param("createdAt", toTimestamp(payment.createdAt()))
            .param("updatedAt", toTimestamp(payment.updatedAt()))
            .update();
        insertEvent(payment.id(), null, payment.status(), payment.createdAt());
    }

    private void insertEvent(UUID paymentId, PaymentStatus from, PaymentStatus to, Instant at) {
        jdbc.sql("""
                INSERT INTO payment_events (payment_id, from_status, to_status, created_at)
                VALUES (:paymentId, :from, :to, :at)
                """)
            .param("paymentId", paymentId)
            .param("from", from == null ? null : from.name())
            .param("to", to.name())
            .param("at", toTimestamp(at))
            .update();
    }

    static OffsetDateTime toTimestamp(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
