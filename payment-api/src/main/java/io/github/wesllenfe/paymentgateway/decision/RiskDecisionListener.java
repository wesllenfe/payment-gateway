package io.github.wesllenfe.paymentgateway.decision;

import io.github.wesllenfe.paymentgateway.events.InvalidEventException;
import io.github.wesllenfe.paymentgateway.events.RiskDecisionEvent;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
class RiskDecisionListener {

    private final RiskDecisionHandler handler;
    private final JsonMapper jsonMapper;

    RiskDecisionListener(RiskDecisionHandler handler, JsonMapper jsonMapper) {
        this.handler = handler;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = Topics.RISK_DECISIONS)
    void onRiskDecision(ConsumerRecord<String, String> record) {
        handler.handle(parse(record));
    }

    private RiskDecisionEvent parse(ConsumerRecord<String, String> record) {
        if (record.value() == null) {
            throw new InvalidEventException("RiskDecision message has no value");
        }
        RiskDecisionEvent decision;
        try {
            decision = jsonMapper.readValue(record.value(), RiskDecisionEvent.class);
        } catch (JacksonException e) {
            throw new InvalidEventException("RiskDecision is not valid JSON", e);
        }
        decision.validate(record.key());
        return decision;
    }
}
