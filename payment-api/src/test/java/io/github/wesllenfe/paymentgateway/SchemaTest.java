package io.github.wesllenfe.paymentgateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.SecureRandom;
import java.time.OffsetDateTime;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@ContextConfiguration(initializers = SharedContainers.class)
@SpringBootTest
class SchemaTest {

    private static final OffsetDateTime NOW = OffsetDateTime.parse("2026-12-31T15:00:00Z");

    @Autowired
    JdbcClient jdbc;

    @Autowired
    TransactionTemplate transactionTemplate;

    @Test
    void defaultProfileDoesNotSeedSampleMerchants() {
        long localScripts = jdbc.sql("SELECT count(*) FROM flyway_schema_history WHERE script LIKE 'R__local%'")
            .query(Long.class).single();
        long sampleMerchants = jdbc.sql("SELECT count(*) FROM merchants WHERE name LIKE 'Local Store%'")
            .query(Long.class).single();

        assertThat(localScripts).isZero();
        assertThat(sampleMerchants).isZero();
    }

    @Test
    @Transactional
    void rejectsNonPositiveAmount() {
        UUID merchantId = insertMerchant();

        assertThatThrownBy(() -> insertPayment(merchantId, 0, "PENDING"))
            .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @Transactional
    void rejectsUnknownStatus() {
        UUID merchantId = insertMerchant();

        assertThatThrownBy(() -> insertPayment(merchantId, 100, "REFUNDED"))
            .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @Transactional
    void rejectsSameIdempotencyKeyTwiceForSameMerchant() {
        UUID merchantId = insertMerchant();
        UUID paymentId = insertPayment(merchantId, 100, "PENDING");
        insertIdempotencyKey(merchantId, "key-1", paymentId);

        assertThatThrownBy(() -> insertIdempotencyKey(merchantId, "key-1", paymentId))
            .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @Transactional
    void allowsSameIdempotencyKeyForDifferentMerchants() {
        UUID first = insertMerchant();
        UUID second = insertMerchant();

        insertIdempotencyKey(first, "key-1", insertPayment(first, 100, "PENDING"));
        insertIdempotencyKey(second, "key-1", insertPayment(second, 100, "PENDING"));

        long keys = jdbc.sql("SELECT count(*) FROM idempotency_keys WHERE idempotency_key = 'key-1'")
            .query(Long.class).single();
        assertThat(keys).isEqualTo(2);
    }

    @Test
    void checksIdempotencyKeyPaymentReferenceOnlyAtCommit() {
        UUID merchantId = transactionTemplate.execute(status -> insertMerchant());

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            insertIdempotencyKey(merchantId, "dangling", UUID.randomUUID());
            long visibleInsideTransaction = jdbc.sql(
                    "SELECT count(*) FROM idempotency_keys WHERE merchant_id = :merchantId")
                .param("merchantId", merchantId).query(Long.class).single();
            assertThat(visibleInsideTransaction).isEqualTo(1);
        })).isInstanceOf(DataIntegrityViolationException.class);

        long persisted = jdbc.sql("SELECT count(*) FROM idempotency_keys WHERE merchant_id = :merchantId")
            .param("merchantId", merchantId).query(Long.class).single();
        assertThat(persisted).isZero();
    }

    private UUID insertMerchant() {
        byte[] hash = new byte[32];
        new SecureRandom().nextBytes(hash);
        return jdbc.sql("INSERT INTO merchants (name, api_key_hash) VALUES ('Schema Test', :hash) RETURNING id")
            .param("hash", hash)
            .query(UUID.class).single();
    }

    private UUID insertPayment(UUID merchantId, long amountInCents, String status) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO payments (id, merchant_id, amount_in_cents, currency, status, created_at, updated_at)
                VALUES (:id, :merchantId, :amount, 'BRL', :status, :now, :now)
                """)
            .param("id", id)
            .param("merchantId", merchantId)
            .param("amount", amountInCents)
            .param("status", status)
            .param("now", NOW)
            .update();
        return id;
    }

    private void insertIdempotencyKey(UUID merchantId, String key, UUID paymentId) {
        jdbc.sql("""
                INSERT INTO idempotency_keys (merchant_id, idempotency_key, request_hash, payment_id, created_at)
                VALUES (:merchantId, :key, :hash, :paymentId, :now)
                """)
            .param("merchantId", merchantId)
            .param("key", key)
            .param("hash", new byte[32])
            .param("paymentId", paymentId)
            .param("now", NOW)
            .update();
    }
}
