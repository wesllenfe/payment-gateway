package io.github.wesllenfe.paymentgateway.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

class PaymentStatusTest {

    @ParameterizedTest
    @CsvSource({
        "PENDING, APPROVED",
        "PENDING, DECLINED",
        "PENDING, EXPIRED"
    })
    void allowsTransition(PaymentStatus from, PaymentStatus to) {
        assertThat(from.transitionTo(to)).isEqualTo(to);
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
        assertThatThrownBy(() -> from.transitionTo(to))
            .isInstanceOfSatisfying(InvalidPaymentTransitionException.class, e -> {
                assertThat(e.getFrom()).isEqualTo(from);
                assertThat(e.getTo()).isEqualTo(to);
            })
            .hasMessage("Cannot transition payment from " + from + " to " + to);
    }

    @ParameterizedTest
    @EnumSource(PaymentStatus.class)
    void rejectsNullTarget(PaymentStatus from) {
        assertThatNullPointerException().isThrownBy(() -> from.canTransitionTo(null));
        assertThatNullPointerException().isThrownBy(() -> from.transitionTo(null));
    }
}