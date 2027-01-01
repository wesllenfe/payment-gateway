package io.github.wesllenfe.paymentgateway.outbox;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxRepository {

    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void append(UUID eventId, UUID aggregateId, String topic, String payload, Instant createdAt) {
        jdbc.sql("""
                INSERT INTO outbox_events (event_id, aggregate_id, topic, payload, created_at)
                VALUES (:eventId, :aggregateId, :topic, CAST(:payload AS json), :createdAt)
                """)
            .param("eventId", eventId)
            .param("aggregateId", aggregateId)
            .param("topic", topic)
            .param("payload", payload)
            .param("createdAt", OffsetDateTime.ofInstant(createdAt, ZoneOffset.UTC))
            .update();
    }
}
