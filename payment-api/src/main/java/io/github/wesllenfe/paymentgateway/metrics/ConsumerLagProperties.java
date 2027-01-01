package io.github.wesllenfe.paymentgateway.metrics;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("payment-gateway.metrics.consumer-lag")
public record ConsumerLagProperties(Duration interval, Duration timeout, Map<String, String> groups) {

    public ConsumerLagProperties {
        groups = Map.copyOf(groups);
    }
}
