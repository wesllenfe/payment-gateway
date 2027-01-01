package io.github.wesllenfe.paymentgateway.config;

import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration(proxyBeanMethods = false)
public class KafkaTopicsConfig {

    static final int PARTITIONS = 3;

    @Bean
    KafkaAdmin.NewTopics paymentGatewayTopics() {
        return new KafkaAdmin.NewTopics(
            topic(Topics.PAYMENTS_CREATED),
            topic(Topics.RISK_DECISIONS),
            topic(Topics.RISK_DECISIONS_DLT));
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(PARTITIONS).replicas(1).build();
    }
}
