package io.github.wesllenfe.paymentgateway.payment;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import tools.jackson.databind.JsonNode;

class PaymentQueryTest extends HttpIntegrationTest {

    @Test
    void returnsOwnPaymentById() {
        TestMerchant merchant = createMerchant();
        HttpResponse<String> created = createPayment(merchant, 1500);
        String id = json(created).get("id").asString();

        HttpResponse<String> response = get(merchant, "/payments/" + id);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(json(response)).isEqualTo(json(created));
    }

    @Test
    void returnsNotFoundForUnknownPayment() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = get(merchant, "/payments/" + UUID.randomUUID());

        assertThat(response.statusCode()).isEqualTo(404);
    }

    @Test
    void paginatesNewestFirstWithoutRepeatingOrSkipping() {
        TestMerchant merchant = createMerchant();
        List<String> createdIds = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            createdIds.addFirst(json(createPayment(merchant, i * 100L)).get("id").asString());
        }

        List<List<String>> pages = collectPages(merchant, 2);

        assertThat(pages).extracting(List::size).containsExactly(2, 2, 1);
        assertThat(pages.stream().flatMap(List::stream).toList()).containsExactlyElementsOf(createdIds);
    }

    @Test
    void breaksTiesOnSameCreationInstantById() {
        TestMerchant merchant = createMerchant();
        OffsetDateTime sameInstant = OffsetDateTime.parse("2026-12-31T15:00:00.123456Z");
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            UUID id = UUID.randomUUID();
            ids.add(id);
            jdbc.sql("""
                    INSERT INTO payments (id, merchant_id, amount_in_cents, currency, status, created_at, updated_at)
                    VALUES (:id, :merchantId, 100, 'BRL', 'APPROVED', :at, :at)
                    """)
                .param("id", id).param("merchantId", merchant.id()).param("at", sameInstant).update();
        }
        List<String> expected = ids.stream().map(UUID::toString).sorted(Comparator.reverseOrder()).toList();

        List<List<String>> pages = collectPages(merchant, 1);

        assertThat(pages).hasSize(4);
        assertThat(pages.stream().flatMap(List::stream).toList()).containsExactlyElementsOf(expected);
    }

    @Test
    void returnsEmptyPageWithoutCursorForMerchantWithoutPayments() {
        TestMerchant merchant = createMerchant();

        JsonNode page = json(get(merchant, "/payments"));

        assertThat(page.get("data").isEmpty()).isTrue();
        assertThat(page.get("nextCursor").isNull()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"?cursor=not-a-cursor", "?cursor=bm90LWEtY3Vyc29y", "?limit=0", "?limit=101", "?limit=abc"})
    void rejectsInvalidPaginationParameters(String query) {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = get(merchant, "/payments" + query);

        assertThat(response.statusCode()).isEqualTo(400);
    }

    @Test
    void rejectsMalformedPaymentId() {
        TestMerchant merchant = createMerchant();

        assertThat(get(merchant, "/payments/not-a-uuid").statusCode()).isEqualTo(400);
    }

    private List<List<String>> collectPages(TestMerchant merchant, int limit) {
        List<List<String>> pages = new ArrayList<>();
        String cursor = null;
        do {
            String path = "/payments?limit=" + limit + (cursor == null ? "" : "&cursor=" + cursor);
            HttpResponse<String> response = get(merchant, path);
            assertThat(response.statusCode()).isEqualTo(200);
            JsonNode page = json(response);
            List<String> ids = new ArrayList<>();
            page.get("data").forEach(payment -> ids.add(payment.get("id").asString()));
            pages.add(ids);
            cursor = page.get("nextCursor").isNull() ? null : page.get("nextCursor").asString();
        } while (cursor != null && pages.size() < 100);
        return pages;
    }

    private HttpResponse<String> createPayment(TestMerchant merchant, long amountInCents) {
        HttpResponse<String> response = send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": " + amountInCents + ", \"currency\": \"BRL\"}"));
        assertThat(response.statusCode()).isEqualTo(201);
        return response;
    }
}
