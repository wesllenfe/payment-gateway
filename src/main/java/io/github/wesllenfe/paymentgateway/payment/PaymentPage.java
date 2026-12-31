package io.github.wesllenfe.paymentgateway.payment;

import java.util.List;

public record PaymentPage(List<PaymentResponse> data, String nextCursor) {
}
