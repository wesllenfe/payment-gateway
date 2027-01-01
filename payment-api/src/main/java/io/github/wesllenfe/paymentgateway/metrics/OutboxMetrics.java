package io.github.wesllenfe.paymentgateway.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
class OutboxMetrics implements MeterBinder {

    private final JdbcClient jdbc;

    OutboxMetrics(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("payments.outbox.pending", this, OutboxMetrics::pendingEvents)
            .description("Outbox events not yet acknowledged by Kafka")
            .register(registry);
        Gauge.builder("payments.outbox.oldest.pending.age", this, OutboxMetrics::oldestPendingAgeSeconds)
            .description("Age of the oldest outbox event not yet acknowledged by Kafka")
            .baseUnit("seconds")
            .register(registry);
    }

    private double pendingEvents() {
        return jdbc.sql("SELECT count(*) FROM outbox_events WHERE sent_at IS NULL").query(Long.class).single();
    }

    private double oldestPendingAgeSeconds() {
        return jdbc.sql("""
                SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)
                FROM outbox_events WHERE sent_at IS NULL
                """)
            .query(Double.class).single();
    }
}
