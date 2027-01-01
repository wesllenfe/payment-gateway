package io.github.wesllenfe.paymentgateway.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import java.net.http.HttpResponse;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.idempotency.IdempotencyKeyRepository;
import io.github.wesllenfe.paymentgateway.outbox.OutboxRepository;

import org.junit.jupiter.api.Test;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

class TransactionRollbackTest extends HttpIntegrationTest {

    private static final String BODY = """
        {"amountInCents": 1500, "currency": "BRL"}
        """;

    @MockitoSpyBean
    IdempotencyKeyRepository idempotencyKeys;

    @MockitoSpyBean
    PaymentRepository payments;

    @MockitoSpyBean
    OutboxRepository outbox;

    @Test
    void failureWhileSavingResponseLeavesNothingPersisted() {
        TestMerchant merchant = createMerchant();
        String key = UUID.randomUUID().toString();
        doThrow(new IllegalStateException("simulated failure after all other writes"))
            .when(idempotencyKeys).saveResponse(any(), any(), anyInt(), any());

        HttpResponse<String> response = send(createPaymentRequest(merchant, key, BODY));

        assertThat(response.statusCode()).isEqualTo(500);
        assertThat(json(response).get("detail").asString()).isEqualTo("Unexpected error");
        verify(idempotencyKeys).reserve(any(), any(), any(), any(), any());
        verify(payments).insert(any());
        verify(outbox).append(any(), any(), any(), any(), any(), any());
        assertThat(count("SELECT count(*) FROM payments WHERE merchant_id = :id", merchant)).isZero();
        assertThat(count("""
                SELECT count(*) FROM payment_events e JOIN payments p ON p.id = e.payment_id
                WHERE p.merchant_id = :id
                """, merchant)).isZero();
        assertThat(count("SELECT count(*) FROM idempotency_keys WHERE merchant_id = :id", merchant)).isZero();
        assertThat(jdbc.sql("""
                SELECT count(*) FROM outbox_events o
                WHERE NOT EXISTS (SELECT 1 FROM payments p WHERE p.id = o.aggregate_id)
                """).query(Long.class).single()).isZero();

        doCallRealMethod().when(idempotencyKeys).saveResponse(any(), any(), anyInt(), any());
        HttpResponse<String> retry = send(createPaymentRequest(merchant, key, BODY));

        assertThat(retry.statusCode()).isEqualTo(201);
        assertThat(retry.headers().firstValue("Idempotent-Replayed")).isEmpty();
        assertThat(count("SELECT count(*) FROM payments WHERE merchant_id = :id", merchant)).isEqualTo(1);
        assertThat(count("""
                SELECT count(*) FROM outbox_events o JOIN payments p ON p.id = o.aggregate_id
                WHERE p.merchant_id = :id
                """, merchant)).isEqualTo(1);
    }

    private long count(String sql, TestMerchant merchant) {
        return jdbc.sql(sql).param("id", merchant.id()).query(Long.class).single();
    }
}
