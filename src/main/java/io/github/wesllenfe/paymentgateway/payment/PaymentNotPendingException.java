package io.github.wesllenfe.paymentgateway.payment;

import java.util.UUID;

public class PaymentNotPendingException extends RuntimeException {

    public PaymentNotPendingException(UUID paymentId) {
        super("Payment " + paymentId + " is no longer PENDING");
    }
}
