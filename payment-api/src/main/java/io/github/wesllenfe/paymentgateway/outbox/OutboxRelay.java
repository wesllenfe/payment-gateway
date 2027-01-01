package io.github.wesllenfe.paymentgateway.outbox;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.github.wesllenfe.paymentgateway.tracing.TraceContext;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate transaction;
    private final OutboxProperties properties;
    private final Clock clock;
    private final TraceContext traceContext;

    public OutboxRelay(OutboxRepository outbox, KafkaTemplate<String, String> kafka, TransactionTemplate transaction,
                       OutboxProperties properties, Clock clock, TraceContext traceContext) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.transaction = transaction;
        this.properties = properties;
        this.clock = clock;
        this.traceContext = traceContext;
    }

    public void relay() {
        while (publishBatch() == properties.batchSize()) {
            log.debug("Outbox batch was full, publishing the next one");
        }
    }

    public int publishBatch() {
        Integer published = transaction.execute(status -> {
            List<OutboxEvent> batch = outbox.lockUnsent(properties.batchSize());
            List<Long> sent = new ArrayList<>(batch.size());
            for (OutboxEvent event : batch) {
                if (!traceContext.inChildSpan(event.traceParent(), "outbox publish", () -> send(event))) {
                    break;
                }
                sent.add(event.position());
            }
            outbox.markSent(sent, clock.instant());
            return sent.size();
        });
        return published == null ? 0 : published;
    }

    private boolean send(OutboxEvent event) {
        try {
            kafka.send(event.topic(), event.aggregateId().toString(), event.payload())
                .get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            log.warn("Could not publish outbox event {} to {}; it stays pending: {}",
                event.eventId(), event.topic(), e.toString());
            return false;
        }
    }
}
