package io.github.wesllenfe.paymentgateway.decision;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "payment-gateway.kafka.decisions.batch-size=100")
class BatchRiskDecisionConsumerTest extends RiskDecisionConsumerTest {
}
