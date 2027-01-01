package io.github.wesllenfe.riskservice.kafka;

import java.util.concurrent.TimeUnit;

import io.github.wesllenfe.riskservice.events.InvalidEventException;
import io.github.wesllenfe.riskservice.events.PaymentCreatedEvent;
import io.github.wesllenfe.riskservice.events.RiskDecisionEvent;
import io.github.wesllenfe.riskservice.events.Topics;
import io.github.wesllenfe.riskservice.rules.RiskEvaluator;
import io.github.wesllenfe.riskservice.rules.RiskRequest;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
class PaymentCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentCreatedListener.class);

    private final RiskEvaluator riskEvaluator;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper jsonMapper;
    private final RiskServiceProperties properties;
    private final MeterRegistry registry;

    PaymentCreatedListener(RiskEvaluator riskEvaluator, KafkaTemplate<String, String> kafka, JsonMapper jsonMapper,
                           RiskServiceProperties properties, MeterRegistry registry) {
        this.riskEvaluator = riskEvaluator;
        this.kafka = kafka;
        this.jsonMapper = jsonMapper;
        this.properties = properties;
        this.registry = registry;
    }

    @KafkaListener(topics = Topics.PAYMENTS_CREATED)
    void onPaymentCreated(ConsumerRecord<String, String> record) throws Exception {
        PaymentCreatedEvent event = parse(record);
        RiskDecisionEvent decision = RiskDecisionEvent.of(event, riskEvaluator.evaluate(
            new RiskRequest(event.amountInCents(), event.currency(), event.createdAt())));
        kafka.send(Topics.RISK_DECISIONS, event.paymentId().toString(), jsonMapper.writeValueAsString(decision))
            .get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
        Counter.builder("risk.decisions")
            .description("Risk decisions published, by decision")
            .tag("decision", decision.decision().name())
            .register(registry)
            .increment();
        log.info("Published {} decision {} for payment {}", decision.decision(), decision.eventId(),
            decision.paymentId());
    }

    private PaymentCreatedEvent parse(ConsumerRecord<String, String> record) {
        if (record.value() == null) {
            throw new InvalidEventException("PaymentCreated message has no value");
        }
        PaymentCreatedEvent event;
        try {
            event = jsonMapper.readValue(record.value(), PaymentCreatedEvent.class);
        } catch (JacksonException e) {
            throw new InvalidEventException("PaymentCreated is not valid JSON", e);
        }
        event.validate(record.key());
        return event;
    }
}
