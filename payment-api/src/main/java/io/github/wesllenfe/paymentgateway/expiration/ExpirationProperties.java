package io.github.wesllenfe.paymentgateway.expiration;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("payment-gateway.expiration")
public record ExpirationProperties(Duration pendingTimeout, Duration pollInterval, int batchSize) {

    public ExpirationProperties {
        if (pendingTimeout.isNegative() || pendingTimeout.isZero()) {
            throw new IllegalArgumentException("pendingTimeout must be positive");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
    }
}
