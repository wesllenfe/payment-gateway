package io.github.wesllenfe.paymentgateway.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;

import io.github.wesllenfe.paymentgateway.payment.DeclineReason;
import io.github.wesllenfe.paymentgateway.payment.PaymentStatus;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class RiskDecisionContractTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void readsTheDecisionExampleProducedByRiskService() throws IOException {
        JsonNode example;
        try (InputStream in = getClass().getResourceAsStream("/contracts/risk.decisions.v1.json")) {
            example = jsonMapper.readTree(in);
        }

        RiskDecisionEvent decision = jsonMapper.treeToValue(example, RiskDecisionEvent.class);

        decision.validate(example.get("paymentId").asString());
        assertThat(decision.eventId()).hasToString(example.get("eventId").asString());
        assertThat(decision.targetStatus()).isEqualTo(PaymentStatus.DECLINED);
        assertThat(decision.declineReasons()).containsExactly(DeclineReason.CURRENCY_NOT_SUPPORTED);
    }
}
