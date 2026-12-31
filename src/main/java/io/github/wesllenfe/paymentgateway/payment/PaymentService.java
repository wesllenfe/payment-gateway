package io.github.wesllenfe.paymentgateway.payment;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.merchant.AuthenticatedMerchant;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

@Service
public class PaymentService {

    private final PaymentRepository payments;
    private final Clock clock;
    private final JsonMapper jsonMapper;

    public PaymentService(PaymentRepository payments, Clock clock, JsonMapper jsonMapper) {
        this.payments = payments;
        this.clock = clock;
        this.jsonMapper = jsonMapper;
    }

    @Transactional
    public PaymentResult create(AuthenticatedMerchant merchant, String idempotencyKey, CreatePaymentRequest request) {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        Payment payment = Payment.pending(UUID.randomUUID(), merchant.id(), request.amountInCents(),
            request.currency(), now);
        payments.insert(payment);

        String body = jsonMapper.writeValueAsString(PaymentResponse.from(payment));
        return new PaymentResult(payment.id(), HttpStatus.CREATED.value(), body, false);
    }
}
