package io.github.wesllenfe.paymentgateway.decision;

import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnExpression("${payment-gateway.kafka.decisions.batch-size:0} == 0")
class RiskDecisionListener {

    private final RiskDecisionHandler handler;
    private final RiskDecisionParser parser;

    RiskDecisionListener(RiskDecisionHandler handler, RiskDecisionParser parser) {
        this.handler = handler;
        this.parser = parser;
    }

    @KafkaListener(topics = Topics.RISK_DECISIONS)
    void onRiskDecision(ConsumerRecord<String, String> record) {
        handler.handle(parser.traced(record));
    }
}
