package io.github.wesllenfe.paymentgateway.decision;

import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

final class DecisionTestSupport {

    private DecisionTestSupport() {
    }

    static UUID sendDecision(UUID paymentId, String decision, List<String> reasons) {
        UUID eventId = UUID.randomUUID();
        sendDecision(eventId, paymentId, decision, reasons);
        return eventId;
    }

    static void sendDecision(UUID eventId, UUID paymentId, String decision, List<String> reasons) {
        KafkaTestSupport.send(SharedContainers.kafka(), Topics.RISK_DECISIONS, paymentId.toString(),
            decisionJson(eventId, paymentId, decision, reasons));
    }

    static String decisionJson(UUID eventId, UUID paymentId, String decision, List<String> reasons) {
        String reasonList = String.join(",", reasons.stream().map(r -> "\"" + r + "\"").toList());
        return """
            {"eventId":"%s","causationId":"%s","paymentId":"%s","decision":"%s","reasons":[%s]}
            """.formatted(eventId, UUID.randomUUID(), paymentId, decision, reasonList).strip();
    }
}
