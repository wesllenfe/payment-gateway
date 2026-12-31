package io.github.wesllenfe.paymentgateway.payment;

public enum PaymentStatus {
    PENDING, APPROVED, DECLINED, EXPIRED;

    public boolean canTransitionTo(PaymentStatus next) {
        return switch (this) {
            case PENDING -> next == APPROVED || next == DECLINED || next == EXPIRED;
            case APPROVED, DECLINED, EXPIRED -> false;
        };
    }

    public PaymentStatus transitionTo(PaymentStatus next) {
        if (!canTransitionTo(next)) {
            throw new InvalidPaymentTransitionException(this, next);
        }
        return next;
    }
}