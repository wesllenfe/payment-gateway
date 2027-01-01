package io.github.wesllenfe.paymentgateway.decision;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import io.github.wesllenfe.paymentgateway.events.RiskDecisionEvent;
import io.github.wesllenfe.paymentgateway.payment.Payment;
import io.github.wesllenfe.paymentgateway.payment.PaymentRepository;
import io.github.wesllenfe.paymentgateway.payment.PaymentStatus;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RiskDecisionHandler {

    private static final Logger log = LoggerFactory.getLogger(RiskDecisionHandler.class);

    private final PaymentRepository payments;
    private final ProcessedEventRepository processedEvents;
    private final Clock clock;

    public RiskDecisionHandler(PaymentRepository payments, ProcessedEventRepository processedEvents, Clock clock) {
        this.payments = payments;
        this.processedEvents = processedEvents;
        this.clock = clock;
    }

    @Transactional
    public ProcessingOutcome handle(RiskDecisionEvent decision) {
        Payment payment = payments.findByIdForUpdate(decision.paymentId())
            .orElseThrow(() -> new UnknownPaymentException(decision.paymentId()));
        if (processedEvents.exists(decision.eventId())) {
            log.info("Skipping duplicate risk decision {} for payment {}", decision.eventId(), payment.id());
            return ProcessingOutcome.DUPLICATE;
        }

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        ProcessingOutcome outcome;
        if (payment.status() == PaymentStatus.PENDING) {
            payments.transitionFromPending(payment, decision.targetStatus(), decision.declineReasons(), now);
            outcome = ProcessingOutcome.APPLIED;
        } else {
            log.warn("Ignoring late risk decision {} ({}) for payment {} already {}", decision.eventId(),
                decision.decision(), payment.id(), payment.status());
            outcome = ProcessingOutcome.IGNORED_NOT_PENDING;
        }
        processedEvents.insert(decision.eventId(), payment.id(), outcome, now);
        return outcome;
    }
}
