package io.github.wesllenfe.paymentgateway.events;

import java.time.Instant;
import java.util.UUID;

public record PaymentCreatedEvent(
    UUID eventId,
    UUID paymentId,
    long amountInCents,
    String currency,
    Instant createdAt
) {
}
