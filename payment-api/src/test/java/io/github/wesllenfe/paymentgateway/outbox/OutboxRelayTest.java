package io.github.wesllenfe.paymentgateway.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.KafkaTestSupport;
import io.github.wesllenfe.paymentgateway.PrometheusScrape;
import io.github.wesllenfe.paymentgateway.metrics.OutboxMetrics;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.kafka.KafkaContainer;

@TestPropertySource(properties = "payment-gateway.outbox.scheduler-enabled=false")
class OutboxRelayTest extends HttpIntegrationTest {

    @Autowired
    OutboxRelay relay;

    @Autowired
    OutboxMetrics outboxMetrics;

    KafkaContainer kafka = SharedContainers.kafka();

    @Autowired
    DataSource dataSource;

    @BeforeEach
    void drainOutbox() {
        relay.relay();
        assertThat(unsent()).isZero();
    }

    @Test
    void publishesWithThePaymentIdAsKeyAndMarksTheEventSent() {
        UUID paymentId = createPayment(createMerchant());
        String payload = payloadOf(paymentId);

        assertThat(relay.publishBatch()).isEqualTo(1);

        assertThat(unsent()).isZero();
        List<ConsumerRecord<String, String>> records = readUntil(Topics.PAYMENTS_CREATED, List.of(paymentId));
        assertThat(records).filteredOn(r -> r.key().equals(paymentId.toString()))
            .singleElement()
            .satisfies(r -> assertThat(r.value()).isEqualTo(payload));
    }

    @Test
    void skipsEventsLockedByAnotherRelayInsteadOfWaiting() throws Exception {
        TestMerchant merchant = createMerchant();
        UUID locked = createPayment(merchant);
        UUID free = createPayment(merchant);

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (PreparedStatement lock = other.prepareStatement(
                    "SELECT 1 FROM outbox_events WHERE aggregate_id = ? FOR UPDATE")) {
                lock.setObject(1, locked);
                lock.executeQuery();
            }

            try {
                int published = assertTimeoutPreemptively(Duration.ofSeconds(5), () -> relay.publishBatch());
                assertThat(published).isEqualTo(1);
                assertThat(isSent(free)).isTrue();
                assertThat(isSent(locked)).isFalse();
            } finally {
                other.rollback();
            }
        }

        assertThat(relay.publishBatch()).isEqualTo(1);
        assertThat(isSent(locked)).isTrue();
    }

    @Test
    void concurrentRelaysPublishEachEventExactlyOnce() throws Exception {
        TestMerchant merchant = createMerchant();
        List<UUID> paymentIds = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            paymentIds.add(createPayment(merchant));
        }

        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Callable<Integer>> relays = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                relays.add(() -> {
                    int total = 0;
                    int published;
                    while ((published = relay.publishBatch()) > 0) {
                        total += published;
                    }
                    return total;
                });
            }
            int total = 0;
            for (Future<Integer> result : pool.invokeAll(relays)) {
                total += result.get();
            }
            assertThat(total).isEqualTo(paymentIds.size());
        } finally {
            pool.shutdownNow();
        }

        assertThat(unsent()).isZero();
        Map<String, Long> perKey = readUntil(Topics.PAYMENTS_CREATED, paymentIds).stream()
            .filter(r -> paymentIds.contains(UUID.fromString(r.key())))
            .collect(Collectors.groupingBy(ConsumerRecord::key, Collectors.counting()));
        assertThat(perKey).hasSize(paymentIds.size()).allSatisfy((key, count) -> assertThat(count).isEqualTo(1));
    }

    @Test
    void outboxGaugesReportPendingEventsUntilTheyArePublished() {
        TestMerchant merchant = createMerchant();
        createPayment(merchant);
        createPayment(merchant);

        outboxMetrics.refresh();
        PrometheusScrape pending = scrape();
        assertThat(pending.valueOrZero("payments_outbox_pending", Map.of())).isEqualTo(2);
        assertThat(pending.valueOrZero("payments_outbox_oldest_pending_age_seconds", Map.of())).isGreaterThan(0);

        relay.relay();

        outboxMetrics.refresh();
        PrometheusScrape published = scrape();
        assertThat(published.valueOrZero("payments_outbox_pending", Map.of())).isZero();
        assertThat(published.valueOrZero("payments_outbox_oldest_pending_age_seconds", Map.of())).isZero();
    }

    private PrometheusScrape scrape() {
        return new PrometheusScrape(send(request("/actuator/prometheus").GET().build()).body());
    }

    private List<ConsumerRecord<String, String>> readUntil(String topic, List<UUID> keys) {
        List<String> expected = keys.stream().map(UUID::toString).toList();
        return KafkaTestSupport.readAll(kafka, topic,
            records -> records.stream().map(ConsumerRecord::key).collect(Collectors.toSet()).containsAll(expected),
            Duration.ofSeconds(30));
    }

    private UUID createPayment(TestMerchant merchant) {
        return UUID.fromString(json(send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"))).get("id").asString());
    }

    private String payloadOf(UUID paymentId) {
        return jdbc.sql("SELECT payload::text FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(String.class).single();
    }

    private boolean isSent(UUID paymentId) {
        return jdbc.sql("SELECT sent_at IS NOT NULL FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(Boolean.class).single();
    }

    private long unsent() {
        return jdbc.sql("SELECT count(*) FROM outbox_events WHERE sent_at IS NULL").query(Long.class).single();
    }
}
