package io.github.wesllenfe.paymentgateway.events;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.payment.DeclineReason;
import io.github.wesllenfe.paymentgateway.payment.PaymentStatus;

public record RiskDecisionEvent(
    UUID eventId,
    UUID causationId,
    UUID paymentId,
    String decision,
    List<String> reasons
) {

    public void validate(String messageKey) {
        if (eventId == null || causationId == null || paymentId == null || decision == null || reasons == null) {
            throw new InvalidEventException("RiskDecision is missing required fields");
        }
        if (!paymentId.toString().equals(messageKey)) {
            throw new InvalidEventException("Message key does not match paymentId");
        }
        PaymentStatus status = targetStatus();
        Set<DeclineReason> parsed = declineReasons();
        if ((status == PaymentStatus.APPROVED) != parsed.isEmpty()) {
            throw new InvalidEventException("APPROVED needs no reasons and DECLINED needs at least one");
        }
    }

    public PaymentStatus targetStatus() {
        return switch (decision) {
            case "APPROVED" -> PaymentStatus.APPROVED;
            case "DECLINED" -> PaymentStatus.DECLINED;
            default -> throw new InvalidEventException("Unknown risk decision: " + decision);
        };
    }

    public Set<DeclineReason> declineReasons() {
        Set<DeclineReason> parsed = EnumSet.noneOf(DeclineReason.class);
        for (String reason : reasons) {
            try {
                parsed.add(DeclineReason.valueOf(reason));
            } catch (IllegalArgumentException | NullPointerException e) {
                throw new InvalidEventException("Unknown decline reason: " + reason, e);
            }
        }
        return parsed;
    }
}
