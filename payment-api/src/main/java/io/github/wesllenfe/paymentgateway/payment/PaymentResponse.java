package io.github.wesllenfe.paymentgateway.payment;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.risk.DeclineReason;

public record PaymentResponse(
    UUID id,
    long amountInCents,
    String currency,
    PaymentStatus status,
    List<DeclineReason> declineReasons,
    Instant createdAt
) {

    public static PaymentResponse from(Payment payment) {
        List<DeclineReason> reasons = payment.declineReasons().stream().sorted().toList();
        return new PaymentResponse(payment.id(), payment.amountInCents(), payment.currency(), payment.status(),
            reasons, payment.createdAt());
    }
}
