package io.github.wesllenfe.paymentgateway.outbox;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("payment-gateway.outbox")
public record OutboxProperties(int batchSize, Duration pollInterval, Duration sendTimeout) {

    public OutboxProperties {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
    }
}
