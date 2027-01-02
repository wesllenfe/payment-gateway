package io.github.wesllenfe.paymentgateway.tracing;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "payment-gateway.kafka.decisions.batch-size=100")
class BatchTracePropagationTest extends TracePropagationTest {
}
