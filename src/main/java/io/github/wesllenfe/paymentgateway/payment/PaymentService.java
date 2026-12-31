package io.github.wesllenfe.paymentgateway.payment;

import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.idempotency.IdempotencyKeyRepository;
import io.github.wesllenfe.paymentgateway.idempotency.IdempotencyKeyReusedException;
import io.github.wesllenfe.paymentgateway.idempotency.RequestHasher;
import io.github.wesllenfe.paymentgateway.idempotency.StoredIdempotencyKey;
import io.github.wesllenfe.paymentgateway.merchant.AuthenticatedMerchant;
import io.github.wesllenfe.paymentgateway.risk.RiskDecision;
import io.github.wesllenfe.paymentgateway.risk.RiskEvaluator;
import io.github.wesllenfe.paymentgateway.risk.RiskRequest;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

@Service
public class PaymentService {

    static final Duration IDEMPOTENCY_LOCK_TIMEOUT = Duration.ofSeconds(2);

    private final PaymentRepository payments;
    private final IdempotencyKeyRepository idempotencyKeys;
    private final RequestHasher requestHasher;
    private final RiskEvaluator riskEvaluator;
    private final Clock clock;
    private final JsonMapper jsonMapper;

    public PaymentService(PaymentRepository payments, IdempotencyKeyRepository idempotencyKeys,
                          RequestHasher requestHasher, RiskEvaluator riskEvaluator, Clock clock,
                          JsonMapper jsonMapper) {
        this.payments = payments;
        this.idempotencyKeys = idempotencyKeys;
        this.requestHasher = requestHasher;
        this.riskEvaluator = riskEvaluator;
        this.clock = clock;
        this.jsonMapper = jsonMapper;
    }

    @Transactional
    public PaymentResult create(AuthenticatedMerchant merchant, String idempotencyKey, CreatePaymentRequest request) {
        idempotencyKeys.setLockTimeoutForCurrentTransaction(IDEMPOTENCY_LOCK_TIMEOUT);
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        UUID paymentId = UUID.randomUUID();
        byte[] requestHash = requestHasher.hash(request);

        if (!idempotencyKeys.reserve(merchant.id(), idempotencyKey, requestHash, paymentId, now)) {
            return replay(merchant, idempotencyKey, requestHash);
        }

        Payment pending = Payment.pending(paymentId, merchant.id(), request.amountInCents(), request.currency(), now);
        payments.insert(pending);

        RiskDecision decision = riskEvaluator.evaluate(
            new RiskRequest(pending.amountInCents(), pending.currency(), pending.createdAt()));
        PaymentStatus target = decision.approved() ? PaymentStatus.APPROVED : PaymentStatus.DECLINED;
        Payment evaluated = payments.transitionFromPending(pending, target, decision.reasons(), now);

        String body = jsonMapper.writeValueAsString(PaymentResponse.from(evaluated));
        idempotencyKeys.saveResponse(merchant.id(), idempotencyKey, HttpStatus.CREATED.value(), body);
        return new PaymentResult(paymentId, HttpStatus.CREATED.value(), body, false);
    }

    private PaymentResult replay(AuthenticatedMerchant merchant, String idempotencyKey, byte[] requestHash) {
        StoredIdempotencyKey stored = idempotencyKeys.find(merchant.id(), idempotencyKey)
            .filter(StoredIdempotencyKey::hasResponse)
            .orElseThrow(() -> new IllegalStateException(
                "Idempotency key conflicted but no committed response was found"));
        if (!MessageDigest.isEqual(stored.requestHash(), requestHash)) {
            throw new IdempotencyKeyReusedException(idempotencyKey);
        }
        return new PaymentResult(stored.paymentId(), stored.responseStatus(), stored.responseBody(), true);
    }
}
