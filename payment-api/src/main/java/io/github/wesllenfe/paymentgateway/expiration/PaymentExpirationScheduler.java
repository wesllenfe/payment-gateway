package io.github.wesllenfe.paymentgateway.expiration;

import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnBooleanProperty(name = "payment-gateway.expiration.scheduler-enabled", matchIfMissing = true)
class PaymentExpirationScheduler {

    private final PaymentExpirer expirer;
    private final ExpirationProperties properties;

    PaymentExpirationScheduler(PaymentExpirer expirer, ExpirationProperties properties) {
        this.expirer = expirer;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${payment-gateway.expiration.poll-interval}")
    void expire() {
        int expired;
        do {
            expired = expirer.expireBatch();
        } while (expired == properties.batchSize());
    }
}
