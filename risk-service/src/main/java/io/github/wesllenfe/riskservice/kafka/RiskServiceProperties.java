package io.github.wesllenfe.riskservice.kafka;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("risk-service")
public record RiskServiceProperties(Duration sendTimeout, Retry retry) {

    public record Retry(Duration initialInterval, double multiplier, Duration maxInterval) {
    }
}
