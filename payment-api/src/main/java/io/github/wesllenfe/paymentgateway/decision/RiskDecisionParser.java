package io.github.wesllenfe.paymentgateway.decision;

import io.github.wesllenfe.paymentgateway.events.InvalidEventException;
import io.github.wesllenfe.paymentgateway.events.RiskDecisionEvent;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
class RiskDecisionParser {

    private final JsonMapper jsonMapper;

    RiskDecisionParser(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    TracedDecision traced(ConsumerRecord<String, String> record) {
        Header traceParent = record.headers().lastHeader("traceparent");
        return new TracedDecision(parse(record),
            traceParent == null ? null : new String(traceParent.value(), StandardCharsets.UTF_8));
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
