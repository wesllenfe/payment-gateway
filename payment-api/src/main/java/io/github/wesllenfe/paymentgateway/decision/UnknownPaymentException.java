package io.github.wesllenfe.paymentgateway.decision;

import java.util.UUID;

public class UnknownPaymentException extends RuntimeException {

    public UnknownPaymentException(UUID paymentId) {
        super("Risk decision refers to unknown payment " + paymentId);
    }
}
