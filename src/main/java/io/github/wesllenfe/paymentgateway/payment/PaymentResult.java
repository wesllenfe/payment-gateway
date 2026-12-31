package io.github.wesllenfe.paymentgateway.payment;

import java.util.UUID;

public record PaymentResult(UUID paymentId, int httpStatus, String body, boolean replayed) {
}
