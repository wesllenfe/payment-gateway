package io.github.wesllenfe.paymentgateway.config;

import io.github.wesllenfe.paymentgateway.expiration.ExpirationProperties;
import io.github.wesllenfe.paymentgateway.outbox.OutboxProperties;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties({OutboxProperties.class, ExpirationProperties.class})
public class SchedulingConfig {
}
