package io.github.wesllenfe.paymentgateway.metrics;

import java.util.concurrent.atomic.AtomicReference;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxMetrics {

    private final JdbcClient jdbc;
    private final AtomicReference<Double> pending = new AtomicReference<>(Double.NaN);
    private final AtomicReference<Double> oldestPendingAge = new AtomicReference<>(Double.NaN);

    public OutboxMetrics(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        Gauge.builder("payments.outbox.pending", pending, AtomicReference::get)
            .description("Outbox events not yet acknowledged by Kafka, refreshed every 5 seconds")
            .register(registry);
        Gauge.builder("payments.outbox.oldest.pending.age", oldestPendingAge, AtomicReference::get)
            .description("Age of the oldest outbox event not yet acknowledged by Kafka, refreshed every 5 seconds")
            .baseUnit("seconds")
            .register(registry);
    }

    @Scheduled(fixedDelayString = "${payment-gateway.metrics.outbox.interval:5s}")
    public void refresh() {
        jdbc.sql("""
                SELECT count(*) AS pending, coalesce(extract(epoch FROM now() - min(created_at)), 0) AS oldest_age
                FROM outbox_events WHERE sent_at IS NULL
                """)
            .query((rs, rowNum) -> {
                pending.set(rs.getDouble("pending"));
                oldestPendingAge.set(rs.getDouble("oldest_age"));
                return null;
            })
            .list();
    }
}
