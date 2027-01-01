package io.github.wesllenfe.paymentgateway.decision;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ProcessedEventRepository {

    private final JdbcClient jdbc;

    public ProcessedEventRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public boolean exists(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = :eventId)")
            .param("eventId", eventId)
            .query(Boolean.class)
            .single();
    }

    public void insert(UUID eventId, UUID paymentId, ProcessingOutcome outcome, Instant processedAt) {
        jdbc.sql("""
                INSERT INTO processed_events (event_id, payment_id, outcome, processed_at)
                VALUES (:eventId, :paymentId, :outcome, :processedAt)
                """)
            .param("eventId", eventId)
            .param("paymentId", paymentId)
            .param("outcome", outcome.name())
            .param("processedAt", OffsetDateTime.ofInstant(processedAt, ZoneOffset.UTC))
            .update();
    }
}
