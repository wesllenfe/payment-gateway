package io.github.wesllenfe.paymentgateway.metrics;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@EnableConfigurationProperties(ConsumerLagProperties.class)
public class ConsumerLagMonitor implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(ConsumerLagMonitor.class);

    private final Admin admin;
    private final ConsumerLagProperties properties;
    private final Map<String, AtomicReference<Double>> lagByGroup = new ConcurrentHashMap<>();

    public ConsumerLagMonitor(KafkaAdmin kafkaAdmin, ConsumerLagProperties properties, MeterRegistry registry) {
        this.admin = Admin.create(kafkaAdmin.getConfigurationProperties());
        this.properties = properties;
        properties.groups().forEach((group, topic) -> {
            AtomicReference<Double> lag = new AtomicReference<>(Double.NaN);
            lagByGroup.put(group, lag);
            Gauge.builder("kafka.consumer.group.lag", lag, AtomicReference::get)
                .description("Messages in the topic not yet committed by the consumer group, seen by the broker")
                .tag("group", group)
                .tag("topic", topic)
                .register(registry);
        });
    }

    @Scheduled(fixedDelayString = "${payment-gateway.metrics.consumer-lag.interval}")
    public void refresh() {
        properties.groups().forEach((group, topic) -> {
            try {
                lagByGroup.get(group).set((double) lag(group, topic));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                lagByGroup.get(group).set(Double.NaN);
                log.warn("Could not read lag of consumer group {} on {}: {}", group, topic, e.toString());
            }
        });
    }

    long lag(String group, String topic) throws InterruptedException, ExecutionException, TimeoutException {
        long timeout = properties.timeout().toMillis();
        List<TopicPartition> partitions = admin.describeTopics(List.of(topic)).allTopicNames()
            .get(timeout, TimeUnit.MILLISECONDS).get(topic).partitions().stream()
            .map(info -> new TopicPartition(topic, info.partition()))
            .toList();
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
            .partitionsToOffsetAndMetadata().get(timeout, TimeUnit.MILLISECONDS);
        Map<TopicPartition, Long> earliest = offsets(partitions, OffsetSpec.earliest(), timeout);
        Map<TopicPartition, Long> latest = offsets(partitions, OffsetSpec.latest(), timeout);
        long lag = 0;
        for (TopicPartition partition : partitions) {
            OffsetAndMetadata offset = committed.get(partition);
            long position = offset == null ? earliest.get(partition) : offset.offset();
            lag += Math.max(0, latest.get(partition) - position);
        }
        return lag;
    }

    private Map<TopicPartition, Long> offsets(List<TopicPartition> partitions, OffsetSpec spec, long timeout)
            throws InterruptedException, ExecutionException, TimeoutException {
        Map<TopicPartition, ListOffsetsResultInfo> result = admin.listOffsets(
                partitions.stream().collect(Collectors.toMap(partition -> partition, partition -> spec)))
            .all().get(timeout, TimeUnit.MILLISECONDS);
        return result.entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
    }

    @Override
    public void destroy() {
        admin.close();
    }
}
