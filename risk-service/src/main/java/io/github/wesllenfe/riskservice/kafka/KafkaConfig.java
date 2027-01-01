package io.github.wesllenfe.riskservice.kafka;

import io.github.wesllenfe.riskservice.events.InvalidEventException;
import io.github.wesllenfe.riskservice.events.Topics;
import io.github.wesllenfe.riskservice.rules.CompositeRiskEvaluator;
import io.github.wesllenfe.riskservice.rules.RiskEvaluator;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import tools.jackson.core.JacksonException;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(RiskServiceProperties.class)
public class KafkaConfig {

    static final int PARTITIONS = 3;

    @Bean
    RiskEvaluator riskEvaluator() {
        return CompositeRiskEvaluator.standard();
    }

    @Bean
    KafkaAdmin.NewTopics riskServiceTopics() {
        return new KafkaAdmin.NewTopics(
            topic(Topics.PAYMENTS_CREATED),
            topic(Topics.PAYMENTS_CREATED_DLT),
            topic(Topics.RISK_DECISIONS));
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> template, RiskServiceProperties properties) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
            (record, exception) -> new TopicPartition(record.topic() + ".dlt", record.partition()));
        ExponentialBackOff backOff = new ExponentialBackOff(
            properties.retry().initialInterval().toMillis(), properties.retry().multiplier());
        backOff.setMaxInterval(properties.retry().maxInterval().toMillis());
        backOff.setMaxElapsedTime(Long.MAX_VALUE);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidEventException.class, JacksonException.class);
        return handler;
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(PARTITIONS).replicas(1).build();
    }
}
