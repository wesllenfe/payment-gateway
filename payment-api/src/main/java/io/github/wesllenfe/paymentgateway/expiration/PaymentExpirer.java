package io.github.wesllenfe.paymentgateway.expiration;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentExpirer {

    private static final Logger log = LoggerFactory.getLogger(PaymentExpirer.class);

    private final JdbcClient jdbc;
    private final ExpirationProperties properties;
    private final Clock clock;
    private final Counter expiredPayments;

    public PaymentExpirer(JdbcClient jdbc, ExpirationProperties properties, Clock clock, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.clock = clock;
        this.expiredPayments = Counter.builder("payments.expired")
            .description("Payments moved from PENDING to EXPIRED by the expiration job")
            .register(registry);
    }

    @Transactional
    public int expireBatch() {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        int expired = jdbc.sql("""
                WITH overdue AS (
                    SELECT id FROM payments
                    WHERE status = 'PENDING' AND created_at < :cutoff
                    ORDER BY created_at
                    LIMIT :limit
                    FOR UPDATE SKIP LOCKED
                ), expired AS (
                    UPDATE payments p SET status = 'EXPIRED', updated_at = :now
                    FROM overdue
                    WHERE p.id = overdue.id AND p.status = 'PENDING'
                    RETURNING p.id
                )
                INSERT INTO payment_events (payment_id, from_status, to_status, created_at)
                SELECT id, 'PENDING', 'EXPIRED', :now FROM expired
                """)
            .param("cutoff", OffsetDateTime.ofInstant(now.minus(properties.pendingTimeout()), ZoneOffset.UTC))
            .param("limit", properties.batchSize())
            .param("now", OffsetDateTime.ofInstant(now, ZoneOffset.UTC))
            .update();
        expiredPayments.increment(expired);
        if (expired > 0) {
            log.info("Expired {} payments pending for more than {}", expired, properties.pendingTimeout());
        }
        return expired;
    }
}
