package io.github.wesllenfe.paymentgateway.payment;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;

class MerchantIsolationTest extends HttpIntegrationTest {

    private static final String BODY = """
        {"amountInCents": 1500, "currency": "BRL"}
        """;

    @Test
    void merchantCannotReadAnotherMerchantsPayment() {
        TestMerchant owner = createMerchant();
        TestMerchant other = createMerchant();
        String paymentId = json(send(createPaymentRequest(owner, UUID.randomUUID().toString(), BODY)))
            .get("id").asString();

        HttpResponse<String> fromOther = get(other, "/payments/" + paymentId);
        HttpResponse<String> unknown = get(other, "/payments/" + UUID.randomUUID());

        assertThat(get(owner, "/payments/" + paymentId).statusCode()).isEqualTo(200);
        assertThat(fromOther.statusCode()).isEqualTo(404);
        assertThat(json(fromOther).get("detail")).isEqualTo(json(unknown).get("detail"));
        assertThat(fromOther.body()).doesNotContain("1500");
    }

    @Test
    void listingOnlyShowsOwnPaymentsEvenWithAnotherMerchantsCursor() {
        TestMerchant owner = createMerchant();
        TestMerchant other = createMerchant();
        for (int i = 0; i < 3; i++) {
            send(createPaymentRequest(owner, UUID.randomUUID().toString(), BODY));
        }
        String otherPaymentId = json(send(createPaymentRequest(other, UUID.randomUUID().toString(), BODY)))
            .get("id").asString();
        String ownerCursor = json(get(owner, "/payments?limit=1")).get("nextCursor").asString();

        List<String> otherIds = ids(json(get(other, "/payments")));
        List<String> otherIdsWithOwnerCursor = ids(json(get(other, "/payments?cursor=" + ownerCursor)));

        assertThat(ids(json(get(owner, "/payments")))).hasSize(3).doesNotContain(otherPaymentId);
        assertThat(otherIds).containsExactly(otherPaymentId);
        assertThat(otherIdsWithOwnerCursor).isSubsetOf(otherIds);
    }

    @Test
    void sameIdempotencyKeyIsIndependentPerMerchant() {
        TestMerchant first = createMerchant();
        TestMerchant second = createMerchant();
        String sharedKey = "order-42";

        HttpResponse<String> fromFirst = send(createPaymentRequest(first, sharedKey, BODY));
        HttpResponse<String> fromSecond = send(createPaymentRequest(second, sharedKey, BODY));

        assertThat(fromFirst.statusCode()).isEqualTo(201);
        assertThat(fromSecond.statusCode()).isEqualTo(201);
        assertThat(fromSecond.headers().firstValue("Idempotent-Replayed")).isEmpty();
        assertThat(json(fromSecond).get("id")).isNotEqualTo(json(fromFirst).get("id"));
    }

    private static List<String> ids(JsonNode page) {
        List<String> ids = new ArrayList<>();
        page.get("data").forEach(payment -> ids.add(payment.get("id").asString()));
        return ids;
    }
}
