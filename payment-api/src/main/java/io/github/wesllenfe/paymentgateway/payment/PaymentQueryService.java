package io.github.wesllenfe.paymentgateway.payment;

import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.merchant.AuthenticatedMerchant;

import org.springframework.stereotype.Service;

@Service
public class PaymentQueryService {

    private final PaymentRepository payments;

    public PaymentQueryService(PaymentRepository payments) {
        this.payments = payments;
    }

    public PaymentResponse get(AuthenticatedMerchant merchant, UUID paymentId) {
        return payments.findByIdAndMerchant(paymentId, merchant.id())
            .map(PaymentResponse::from)
            .orElseThrow(() -> new PaymentNotFoundException(paymentId));
    }

    public PaymentPage list(AuthenticatedMerchant merchant, String cursor, int limit) {
        PageCursor after = cursor == null ? null : PageCursor.decode(cursor);
        List<Payment> rows = payments.findPage(merchant.id(), after, limit + 1);

        boolean hasMore = rows.size() > limit;
        List<Payment> page = hasMore ? rows.subList(0, limit) : rows;
        String nextCursor = hasMore ? PageCursor.after(page.getLast()).encode() : null;
        return new PaymentPage(page.stream().map(PaymentResponse::from).toList(), nextCursor);
    }
}
