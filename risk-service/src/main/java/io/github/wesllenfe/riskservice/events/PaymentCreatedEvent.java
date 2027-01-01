package io.github.wesllenfe.riskservice.events;

import java.time.Instant;
import java.util.UUID;

public record PaymentCreatedEvent(
    UUID eventId,
    UUID paymentId,
    long amountInCents,
    String currency,
    Instant createdAt
) {

    public void validate(String messageKey) {
        if (eventId == null || paymentId == null || currency == null || createdAt == null) {
            throw new InvalidEventException("PaymentCreated is missing required fields");
        }
        if (amountInCents <= 0) {
            throw new InvalidEventException("PaymentCreated amountInCents must be positive");
        }
        if (!currency.matches("[A-Z]{3}")) {
            throw new InvalidEventException("PaymentCreated currency must be three uppercase letters");
        }
        if (!paymentId.toString().equals(messageKey)) {
            throw new InvalidEventException("Message key does not match paymentId");
        }
    }
}
