package io.github.wesllenfe.paymentgateway.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

class CountingDeadLetterRecoverer extends DeadLetterPublishingRecoverer {

    private final MeterRegistry registry;

    CountingDeadLetterRecoverer(KafkaTemplate<Object, Object> template, MeterRegistry registry) {
        super(template, (record, exception) -> new TopicPartition(record.topic() + ".dlt", record.partition()));
        this.registry = registry;
    }

    @Override
    public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception exception) {
        super.accept(record, consumer, exception);
        Counter.builder("kafka.dead.letters")
            .description("Messages sent to a dead letter topic")
            .tag("topic", record.topic())
            .register(registry)
            .increment();
    }
}
