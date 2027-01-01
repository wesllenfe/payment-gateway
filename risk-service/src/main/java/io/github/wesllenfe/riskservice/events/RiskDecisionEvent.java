package io.github.wesllenfe.riskservice.events;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.riskservice.rules.DeclineReason;
import io.github.wesllenfe.riskservice.rules.RiskDecision;

public record RiskDecisionEvent(
    UUID eventId,
    UUID causationId,
    UUID paymentId,
    Decision decision,
    List<DeclineReason> reasons
) {

    public enum Decision {
        APPROVED,
        DECLINED
    }

    public static RiskDecisionEvent of(PaymentCreatedEvent source, RiskDecision decision) {
        return new RiskDecisionEvent(
            decisionIdFor(source.eventId()),
            source.eventId(),
            source.paymentId(),
            decision.approved() ? Decision.APPROVED : Decision.DECLINED,
            decision.reasons().stream().sorted().toList());
    }

    static UUID decisionIdFor(UUID sourceEventId) {
        return UUID.nameUUIDFromBytes(("risk-decision:" + sourceEventId).getBytes(StandardCharsets.UTF_8));
    }
}
