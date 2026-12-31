package io.github.wesllenfe.paymentgateway.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class PaymentStatusTest {

    @ParameterizedTest
    @CsvSource({
        "PENDING, APPROVED",
        "PENDING, DECLINED",
        "PENDING, EXPIRED"
    })
    void allowsTransition(PaymentStatus from, PaymentStatus to) {
        assertEquals(to, from.transitionTo(to));
    }

    @ParameterizedTest
    @CsvSource({
        "PENDING, PENDING",
        "APPROVED, PENDING",
        "APPROVED, APPROVED",
        "APPROVED, DECLINED",
        "APPROVED, EXPIRED",
        "DECLINED, PENDING",
        "DECLINED, APPROVED",
        "DECLINED, DECLINED",
        "DECLINED, EXPIRED",
        "EXPIRED, PENDING",
        "EXPIRED, APPROVED",
        "EXPIRED, DECLINED",
        "EXPIRED, EXPIRED"
    })
    void rejectsTransition(PaymentStatus from, PaymentStatus to) {
        assertThrows(InvalidPaymentTransitionException.class, () -> from.transitionTo(to));
    }
}