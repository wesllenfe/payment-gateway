package io.github.wesllenfe.paymentgateway.decision;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import io.github.wesllenfe.paymentgateway.events.RiskDecisionEvent;
import io.github.wesllenfe.paymentgateway.payment.Payment;
import io.github.wesllenfe.paymentgateway.payment.PaymentRepository;
import io.github.wesllenfe.paymentgateway.payment.PaymentStatus;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
public class RiskDecisionHandler {

    private static final Logger log = LoggerFactory.getLogger(RiskDecisionHandler.class);

    private final PaymentRepository payments;
    private final ProcessedEventRepository processedEvents;
    private final Clock clock;
    private final MeterRegistry registry;

    public RiskDecisionHandler(PaymentRepository payments, ProcessedEventRepository processedEvents, Clock clock,
                               MeterRegistry registry) {
        this.payments = payments;
        this.processedEvents = processedEvents;
        this.clock = clock;
        this.registry = registry;
    }

    @Transactional
    public ProcessingOutcome handle(RiskDecisionEvent decision) {
        Payment payment = payments.findByIdForUpdate(decision.paymentId())
            .orElseThrow(() -> new UnknownPaymentException(decision.paymentId()));
        if (processedEvents.exists(decision.eventId())) {
            log.info("Skipping duplicate risk decision {} for payment {}", decision.eventId(), payment.id());
            count(ProcessingOutcome.DUPLICATE);
            return ProcessingOutcome.DUPLICATE;
        }

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        ProcessingOutcome outcome;
        if (payment.status() == PaymentStatus.PENDING) {
            payments.transitionFromPending(payment, decision.targetStatus(), decision.declineReasons(), now);
            outcome = ProcessingOutcome.APPLIED;
            Timer timer = Timer.builder("payments.decision.latency")
                .description("Time from payment creation to the commit of the applied risk decision")
                .tag("status", decision.targetStatus().name())
                .register(registry);
            Instant createdAt = payment.createdAt();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    timer.record(Duration.between(createdAt, clock.instant()));
                }
            });
            log.info("Applied {} decision {} to payment {}", decision.decision(), decision.eventId(), payment.id());
        } else {
            log.warn("Ignoring late risk decision {} ({}) for payment {} already {}", decision.eventId(),
                decision.decision(), payment.id(), payment.status());
            outcome = ProcessingOutcome.IGNORED_NOT_PENDING;
        }
        processedEvents.insert(decision.eventId(), payment.id(), outcome, now);
        count(outcome);
        return outcome;
    }

    private void count(ProcessingOutcome outcome) {
        Counter.builder("payments.decisions")
            .description("Risk decisions consumed, by processing outcome")
            .tag("outcome", outcome.name())
            .register(registry)
            .increment();
    }
}
