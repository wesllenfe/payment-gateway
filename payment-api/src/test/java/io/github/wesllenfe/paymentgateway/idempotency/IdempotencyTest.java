package io.github.wesllenfe.paymentgateway.idempotency;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import javax.sql.DataSource;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.payment.CreatePaymentRequest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

class IdempotencyTest extends HttpIntegrationTest {

    private static final String BODY = """
        {"amountInCents": 1500, "currency": "BRL"}
        """;
    private static final CreatePaymentRequest PARSED_BODY = new CreatePaymentRequest(1500L, "BRL");
    private static final int CONCURRENT_REQUESTS = 50;

    @Autowired
    DataSource dataSource;

    @Autowired
    RequestHasher requestHasher;

    @Test
    void replaysSavedResponseForSameKey() {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();

        HttpResponse<String> first = send(createPaymentRequest(merchant, key, BODY));
        HttpResponse<String> second = send(createPaymentRequest(merchant, key, BODY));

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(first.headers().firstValue("Idempotent-Replayed")).isEmpty();
        assertThat(second.statusCode()).isEqualTo(201);
        assertThat(second.headers().firstValue("Idempotent-Replayed")).contains("true");
        assertThat(second.body()).isEqualTo(first.body());
        assertThat(second.headers().firstValue("Location")).isEqualTo(first.headers().firstValue("Location"));
        assertThat(countPayments(merchant)).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{\"amountInCents\": 1501, \"currency\": \"BRL\"}",
        "{\"amountInCents\": 1500, \"currency\": \"USD\"}"
    })
    void rejectsSameKeyWithDifferentBody(String differentBody) {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();
        HttpResponse<String> first = send(createPaymentRequest(merchant, key, BODY));

        HttpResponse<String> second = send(createPaymentRequest(merchant, key, differentBody));

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(second.statusCode()).isEqualTo(422);
        assertThat(second.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("application/problem+json"));
        assertThat(countPayments(merchant)).isEqualTo(1);
        assertThat(savedResponseBody(merchant)).isEqualTo(first.body());
    }

    @Test
    void treatsReformattedBodyWithSameValuesAsSameRequest() {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();
        HttpResponse<String> first = send(createPaymentRequest(merchant, key, BODY));

        HttpResponse<String> second = send(createPaymentRequest(merchant, key,
            "{ \"currency\" : \"BRL\",\n  \"amountInCents\" : 1500 }"));

        assertThat(second.statusCode()).isEqualTo(201);
        assertThat(second.headers().firstValue("Idempotent-Replayed")).contains("true");
        assertThat(second.body()).isEqualTo(first.body());
    }

    @Test
    void fiftySimultaneousRequestsWithSameKeyCreateOnePayment() throws Exception {
        TestMerchant merchant = createMerchant();
        HttpRequest request = createPaymentRequest(merchant, UUID.randomUUID().toString(), BODY);
        CountDownLatch ready = new CountDownLatch(CONCURRENT_REQUESTS);
        CountDownLatch start = new CountDownLatch(1);
        List<HttpResponse<String>> responses = new ArrayList<>();

        try (ExecutorService executor = Executors.newFixedThreadPool(CONCURRENT_REQUESTS)) {
            List<Future<HttpResponse<String>>> futures = new ArrayList<>();
            for (int i = 0; i < CONCURRENT_REQUESTS; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    return send(request);
                }));
            }
            assertThat(ready.await(10, SECONDS)).isTrue();
            start.countDown();
            for (Future<HttpResponse<String>> future : futures) {
                responses.add(future.get(60, SECONDS));
            }
        }

        assertThat(responses).extracting(HttpResponse::statusCode).containsOnly(201);
        assertThat(responses).extracting(HttpResponse::body).containsOnly(responses.getFirst().body());
        assertThat(responses).filteredOn(r -> r.headers().firstValue("Idempotent-Replayed").isEmpty()).hasSize(1);
        assertThat(responses).filteredOn(r -> r.headers().firstValue("Idempotent-Replayed").isPresent())
            .hasSize(CONCURRENT_REQUESTS - 1);

        UUID paymentId = UUID.fromString(json(responses.getFirst()).get("id").asString());
        assertThat(countPayments(merchant)).isEqualTo(1);
        assertThat(paymentIds(merchant)).containsExactly(paymentId);
        assertThat(countEvents(paymentId)).isEqualTo(1);
        assertThat(countKeys(merchant)).isEqualTo(1);
        assertThat(savedResponseBody(merchant)).isEqualTo(responses.getFirst().body());
        assertThat(jdbc.sql("SELECT count(*) FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void returnsConflictWithRetryAfterWhenFirstRequestHoldsKeyTooLong() throws Exception {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();

        try (HeldKey ignored = holdKey(merchant, key)) {
            long startedAt = System.nanoTime();
            HttpResponse<String> response = send(createPaymentRequest(merchant, key, BODY));
            Duration waited = Duration.ofNanos(System.nanoTime() - startedAt);

            assertThat(response.statusCode()).isEqualTo(409);
            assertThat(response.headers().firstValue("Retry-After")).contains("1");
            assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
                type -> assertThat(type).startsWith("application/problem+json"));
            assertThat(waited).isGreaterThanOrEqualTo(Duration.ofMillis(1_900));
            assertThat(countPayments(merchant)).isZero();
        }

        HttpResponse<String> retry = send(createPaymentRequest(merchant, key, BODY));
        assertThat(retry.statusCode()).isEqualTo(201);
        assertThat(retry.headers().firstValue("Idempotent-Replayed")).isEmpty();
        assertThat(countPayments(merchant)).isEqualTo(1);
    }

    @Test
    void processesWaitingRequestWhenFirstTransactionRollsBack() throws Exception {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();
        HttpResponse<String> response;

        try (HeldKey held = holdKey(merchant, key)) {
            CompletableFuture<HttpResponse<String>> waiting =
                CompletableFuture.supplyAsync(() -> send(createPaymentRequest(merchant, key, BODY)));
            awaitRequestBlockedOnIdempotencyKey();
            held.rollback();
            response = waiting.get(10, SECONDS);
        }

        assertThat(response.statusCode()).isEqualTo(201);
        assertThat(response.headers().firstValue("Idempotent-Replayed")).isEmpty();
        assertThat(countPayments(merchant)).isEqualTo(1);
    }

    @Test
    void returnsCommittedResponseWhenFirstTransactionCommitsWhileWaiting() throws Exception {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();
        String committedBody = "{\"from\": \"first transaction\"}";
        HttpResponse<String> response;

        try (HeldKey held = holdKeyWithResponse(merchant, key, committedBody)) {
            CompletableFuture<HttpResponse<String>> waiting =
                CompletableFuture.supplyAsync(() -> send(createPaymentRequest(merchant, key, BODY)));
            awaitRequestBlockedOnIdempotencyKey();
            held.commit();
            response = waiting.get(10, SECONDS);
        }

        assertThat(response.statusCode()).isEqualTo(201);
        assertThat(response.headers().firstValue("Idempotent-Replayed")).contains("true");
        assertThat(response.body()).isEqualTo(committedBody);
        assertThat(countPayments(merchant)).isEqualTo(1);
    }

    private HeldKey holdKey(TestMerchant merchant, String key) throws SQLException {
        HeldKey held = new HeldKey(dataSource.getConnection());
        held.execute("""
                INSERT INTO idempotency_keys (merchant_id, idempotency_key, request_hash, payment_id, created_at)
                VALUES (?, ?, ?, ?, now())
                """, merchant.id(), key, requestHasher.hash(PARSED_BODY), UUID.randomUUID());
        return held;
    }

    private HeldKey holdKeyWithResponse(TestMerchant merchant, String key, String responseBody) throws SQLException {
        UUID paymentId = UUID.randomUUID();
        HeldKey held = new HeldKey(dataSource.getConnection());
        held.execute("""
                INSERT INTO payments (id, merchant_id, amount_in_cents, currency, status, created_at, updated_at)
                VALUES (?, ?, 1500, 'BRL', 'APPROVED', now(), now())
                """, paymentId, merchant.id());
        held.execute("""
                INSERT INTO idempotency_keys (merchant_id, idempotency_key, request_hash, payment_id,
                                              response_status, response_body, created_at)
                VALUES (?, ?, ?, ?, 201, CAST(? AS json), now())
                """, merchant.id(), key, requestHasher.hash(PARSED_BODY), paymentId, responseBody);
        return held;
    }

    private void awaitRequestBlockedOnIdempotencyKey() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            long blocked = jdbc.sql("""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE pid <> pg_backend_pid()
                      AND wait_event_type = 'Lock'
                      AND query LIKE '%INSERT INTO idempotency_keys%'
                    """)
                .query(Long.class).single();
            if (blocked > 0) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("No request blocked on the idempotency key within 2 seconds");
    }

    private long countPayments(TestMerchant merchant) {
        return jdbc.sql("SELECT count(*) FROM payments WHERE merchant_id = :id")
            .param("id", merchant.id()).query(Long.class).single();
    }

    private List<UUID> paymentIds(TestMerchant merchant) {
        return jdbc.sql("SELECT id FROM payments WHERE merchant_id = :id")
            .param("id", merchant.id()).query(UUID.class).list();
    }

    private long countEvents(UUID paymentId) {
        return jdbc.sql("SELECT count(*) FROM payment_events WHERE payment_id = :id")
            .param("id", paymentId).query(Long.class).single();
    }

    private long countKeys(TestMerchant merchant) {
        return jdbc.sql("SELECT count(*) FROM idempotency_keys WHERE merchant_id = :id")
            .param("id", merchant.id()).query(Long.class).single();
    }

    private String savedResponseBody(TestMerchant merchant) {
        return jdbc.sql("SELECT response_body::text FROM idempotency_keys WHERE merchant_id = :id")
            .param("id", merchant.id()).query(String.class).single();
    }

    private static final class HeldKey implements AutoCloseable {

        private final Connection connection;
        private boolean finished;

        HeldKey(Connection connection) throws SQLException {
            this.connection = connection;
            connection.setAutoCommit(false);
        }

        void execute(String sql, Object... params) throws SQLException {
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int i = 0; i < params.length; i++) {
                    statement.setObject(i + 1, params[i]);
                }
                statement.executeUpdate();
            }
        }

        void commit() throws SQLException {
            connection.commit();
            finished = true;
        }

        void rollback() throws SQLException {
            connection.rollback();
            finished = true;
        }

        @Override
        public void close() throws SQLException {
            try {
                if (!finished) {
                    connection.rollback();
                }
                connection.setAutoCommit(true);
            } finally {
                connection.close();
            }
        }
    }
}
