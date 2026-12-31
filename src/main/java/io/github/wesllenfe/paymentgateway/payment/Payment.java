package io.github.wesllenfe.paymentgateway.payment;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.risk.DeclineReason;

public record Payment(
    UUID id,
    UUID merchantId,
    long amountInCents,
    String currency,
    PaymentStatus status,
    Set<DeclineReason> declineReasons,
    Instant createdAt,
    Instant updatedAt
) {

    public Payment {
        declineReasons = Set.copyOf(declineReasons);
    }

    public static Payment pending(UUID id, UUID merchantId, long amountInCents, String currency, Instant now) {
        return new Payment(id, merchantId, amountInCents, currency, PaymentStatus.PENDING, Set.of(), now, now);
    }
}
