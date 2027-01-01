package io.github.wesllenfe.paymentgateway.config;

import java.time.Clock;

import io.github.wesllenfe.paymentgateway.risk.CompositeRiskEvaluator;
import io.github.wesllenfe.paymentgateway.risk.RiskEvaluator;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class ApplicationConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    RiskEvaluator riskEvaluator() {
        return CompositeRiskEvaluator.standard();
    }
}
