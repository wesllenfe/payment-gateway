package io.github.wesllenfe.paymentgateway.payment;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import tools.jackson.databind.JsonNode;

class PaymentApiTest extends HttpIntegrationTest {

    private static final String VALID_BODY = """
        {"amountInCents": 1500, "currency": "BRL"}
        """;

    @Test
    void createsPaymentAndReturnsLocation() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(createPaymentRequest(merchant, UUID.randomUUID().toString(), VALID_BODY));

        assertThat(response.statusCode()).isEqualTo(201);
        JsonNode body = json(response);
        assertThat(response.headers().firstValue("Location")).contains("/payments/" + body.get("id").asString());
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("application/json"));
        assertThat(body.get("amountInCents").asLong()).isEqualTo(1500);
        assertThat(body.get("currency").asString()).isEqualTo("BRL");
        assertThat(body.get("status").asString()).isEqualTo("PENDING");
        assertThat(body.get("declineReasons").isEmpty()).isTrue();
        assertThat(Instant.parse(body.get("createdAt").asString())).isNotNull();
        assertThat(countPayments(merchant)).isEqualTo(1);
        assertThat(eventTransitions(UUID.fromString(body.get("id").asString())))
            .containsExactly("null->PENDING");
    }

    @ParameterizedTest
    @CsvSource({
        "1500,   USD",
        "500001, BRL"
    })
    void leavesRiskToTheRiskServiceAndWritesPaymentCreatedToTheOutbox(long amount, String currency) {
        TestMerchant merchant = createMerchant();
        String body = "{\"amountInCents\": " + amount + ", \"currency\": \"" + currency + "\"}";

        HttpResponse<String> response = send(createPaymentRequest(merchant, UUID.randomUUID().toString(), body));

        assertThat(response.statusCode()).isEqualTo(201);
        JsonNode json = json(response);
        assertThat(json.get("status").asString()).isEqualTo("PENDING");
        UUID paymentId = UUID.fromString(json.get("id").asString());

        JsonNode event = jsonMapper.readTree(jdbc.sql("""
                SELECT payload::text FROM outbox_events
                WHERE aggregate_id = :id AND topic = 'payments.created.v1' AND sent_at IS NULL
                """).param("id", paymentId).query(String.class).single());
        assertThat(event.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(event.get("amountInCents").asLong()).isEqualTo(amount);
        assertThat(event.get("currency").asString()).isEqualTo(currency);
        assertThat(Instant.parse(event.get("createdAt").asString()))
            .isEqualTo(Instant.parse(json.get("createdAt").asString()));
        assertThat(jdbc.sql("SELECT event_id FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(UUID.class).single())
            .isEqualTo(UUID.fromString(event.get("eventId").asString()));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{\"amountInCents\": 0, \"currency\": \"BRL\"}",
        "{\"amountInCents\": -1, \"currency\": \"BRL\"}",
        "{\"currency\": \"BRL\"}",
        "{\"amountInCents\": 100, \"currency\": \"brl\"}",
        "{\"amountInCents\": 100, \"currency\": \"BR\"}",
        "{\"amountInCents\": 100}",
        "{\"amountInCents\": \"abc\", \"currency\": \"BRL\"}",
        "{not json"
    })
    void rejectsInvalidBodyWithoutCreatingPayment(String body) {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(createPaymentRequest(merchant, UUID.randomUUID().toString(), body));

        assertBadRequest(response);
        assertThat(countPayments(merchant)).isZero();
    }

    @Test
    void rejectsMissingIdempotencyKey() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(request("/payments")
            .header("Authorization", "Bearer " + merchant.apiKey())
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(VALID_BODY))
            .build());

        assertBadRequest(response);
        assertThat(countPayments(merchant)).isZero();
    }

    @Test
    void rejectsIdempotencyKeyWithWhitespace() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(createPaymentRequest(merchant, "has space", VALID_BODY));

        assertBadRequest(response);
        assertThat(countPayments(merchant)).isZero();
    }

    @Test
    void rejectsIdempotencyKeyLongerThan255Characters() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(createPaymentRequest(merchant, "k".repeat(256), VALID_BODY));

        assertBadRequest(response);
        assertThat(countPayments(merchant)).isZero();
    }

    @Test
    void rejectsNonJsonContentType() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = send(request("/payments")
            .header("Authorization", "Bearer " + merchant.apiKey())
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .header("Content-Type", "text/plain")
            .POST(HttpRequest.BodyPublishers.ofString(VALID_BODY))
            .build());

        assertThat(response.statusCode()).isEqualTo(415);
        assertThat(countPayments(merchant)).isZero();
    }

    private void assertBadRequest(HttpResponse<String> response) {
        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("application/problem+json"));
    }

    private List<String> eventTransitions(UUID paymentId) {
        return jdbc.sql("""
                SELECT coalesce(from_status, 'null') || '->' || to_status
                FROM payment_events WHERE payment_id = :id ORDER BY id
                """)
            .param("id", paymentId).query(String.class).list();
    }

    private long countPayments(TestMerchant merchant) {
        return jdbc.sql("SELECT count(*) FROM payments WHERE merchant_id = :merchantId")
            .param("merchantId", merchant.id())
            .query(Long.class).single();
    }
}
