package io.github.wesllenfe.paymentgateway.payment;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class PaymentRepository {

    private static final String SELECT_PAYMENT = """
        SELECT id, merchant_id, amount_in_cents, currency, status, decline_reasons, created_at, updated_at
        FROM payments""";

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

    public Payment transitionFromPending(Payment payment, PaymentStatus to, Set<DeclineReason> reasons, Instant at) {
        PaymentStatus target = PaymentStatus.PENDING.transitionTo(to);
        int updated = jdbc.sql("""
                UPDATE payments
                SET status = :status, decline_reasons = :reasons, updated_at = :at
                WHERE id = :id AND status = 'PENDING'
                """)
            .param("status", target.name())
            .param("reasons", reasons.stream().map(DeclineReason::name).sorted().toArray(String[]::new))
            .param("at", toTimestamp(at))
            .param("id", payment.id())
            .update();
        if (updated != 1) {
            throw new PaymentNotPendingException(payment.id());
        }
        insertEvent(payment.id(), PaymentStatus.PENDING, target, at);
        return new Payment(payment.id(), payment.merchantId(), payment.amountInCents(), payment.currency(), target,
            reasons, payment.createdAt(), at);
    }

    public Optional<Payment> findByIdForUpdate(UUID id) {
        return jdbc.sql(SELECT_PAYMENT + " WHERE id = :id FOR UPDATE")
            .param("id", id)
            .query(PaymentRepository::mapPayment)
            .optional();
    }

    public Optional<Payment> findByIdAndMerchant(UUID id, UUID merchantId) {
        return jdbc.sql(SELECT_PAYMENT + " WHERE id = :id AND merchant_id = :merchantId")
            .param("id", id)
            .param("merchantId", merchantId)
            .query(PaymentRepository::mapPayment)
            .optional();
    }

    public List<Payment> findPage(UUID merchantId, PageCursor after, int limit) {
        if (after == null) {
            return jdbc.sql(SELECT_PAYMENT + """
                     WHERE merchant_id = :merchantId
                    ORDER BY created_at DESC, id DESC
                    LIMIT :limit
                    """)
                .param("merchantId", merchantId)
                .param("limit", limit)
                .query(PaymentRepository::mapPayment)
                .list();
        }
        return jdbc.sql(SELECT_PAYMENT + """
                 WHERE merchant_id = :merchantId
                  AND (created_at, id) < (:afterCreatedAt, :afterId)
                ORDER BY created_at DESC, id DESC
                LIMIT :limit
                """)
            .param("merchantId", merchantId)
            .param("afterCreatedAt", toTimestamp(after.createdAt()))
            .param("afterId", after.id())
            .param("limit", limit)
            .query(PaymentRepository::mapPayment)
            .list();
    }

    private static Payment mapPayment(ResultSet rs, int rowNum) throws SQLException {
        Set<DeclineReason> reasons = EnumSet.noneOf(DeclineReason.class);
        for (String reason : (String[]) rs.getArray("decline_reasons").getArray()) {
            reasons.add(DeclineReason.valueOf(reason));
        }
        return new Payment(
            rs.getObject("id", UUID.class),
            rs.getObject("merchant_id", UUID.class),
            rs.getLong("amount_in_cents"),
            rs.getString("currency"),
            PaymentStatus.valueOf(rs.getString("status")),
            reasons,
            rs.getObject("created_at", OffsetDateTime.class).toInstant(),
            rs.getObject("updated_at", OffsetDateTime.class).toInstant());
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
