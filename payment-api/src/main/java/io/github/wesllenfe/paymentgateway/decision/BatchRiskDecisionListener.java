package io.github.wesllenfe.paymentgateway.decision;

import java.util.List;

import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnExpression("${payment-gateway.kafka.decisions.batch-size:0} > 0")
class BatchRiskDecisionListener {

    private static final Logger log = LoggerFactory.getLogger(BatchRiskDecisionListener.class);

    private final RiskDecisionHandler handler;
    private final RiskDecisionParser parser;

    BatchRiskDecisionListener(RiskDecisionHandler handler, RiskDecisionParser parser) {
        this.handler = handler;
        this.parser = parser;
    }

    @KafkaListener(topics = Topics.RISK_DECISIONS, containerFactory = "riskDecisionBatchListenerFactory",
        properties = "max.poll.records=${payment-gateway.kafka.decisions.batch-size}")
    void onRiskDecisions(List<ConsumerRecord<String, String>> records) {
        try {
            handler.handleAll(records.stream().map(parser::traced).toList());
        } catch (RuntimeException batchFailure) {
            log.info("Batch of {} risk decisions failed ({}); processing them one by one", records.size(),
                batchFailure.toString());
            for (int index = 0; index < records.size(); index++) {
                try {
                    handler.handle(parser.traced(records.get(index)));
                } catch (RuntimeException e) {
                    throw new BatchListenerFailedException("Risk decision at index " + index + " failed", e, index);
                }
            }
        }
    }
}
