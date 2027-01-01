package io.github.wesllenfe.paymentgateway.outbox;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxRepository {

    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void append(UUID eventId, UUID aggregateId, String topic, String payload, Instant createdAt,
                       String traceParent) {
        jdbc.sql("""
                INSERT INTO outbox_events (event_id, aggregate_id, topic, payload, created_at, trace_parent)
                VALUES (:eventId, :aggregateId, :topic, CAST(:payload AS json), :createdAt, :traceParent)
                """)
            .param("eventId", eventId)
            .param("aggregateId", aggregateId)
            .param("topic", topic)
            .param("payload", payload)
            .param("createdAt", OffsetDateTime.ofInstant(createdAt, ZoneOffset.UTC))
            .param("traceParent", traceParent)
            .update();
    }

    public List<OutboxEvent> lockUnsent(int limit) {
        return jdbc.sql("""
                SELECT position, event_id, aggregate_id, topic, payload::text AS payload, trace_parent
                FROM outbox_events
                WHERE sent_at IS NULL
                ORDER BY position
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
                """)
            .param("limit", limit)
            .query((rs, rowNum) -> new OutboxEvent(
                rs.getLong("position"),
                rs.getObject("event_id", UUID.class),
                rs.getObject("aggregate_id", UUID.class),
                rs.getString("topic"),
                rs.getString("payload"),
                rs.getString("trace_parent")))
            .list();
    }

    public void markSent(List<Long> positions, Instant sentAt) {
        if (positions.isEmpty()) {
            return;
        }
        int updated = jdbc.sql("""
                UPDATE outbox_events SET sent_at = :sentAt
                WHERE position IN (:positions) AND sent_at IS NULL
                """)
            .param("sentAt", OffsetDateTime.ofInstant(sentAt, ZoneOffset.UTC))
            .param("positions", positions)
            .update();
        if (updated != positions.size()) {
            throw new IllegalStateException("Expected to mark " + positions.size() + " events, marked " + updated);
        }
    }
}
