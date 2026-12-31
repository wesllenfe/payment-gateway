package io.github.wesllenfe.paymentgateway.idempotency;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class IdempotencyKeyRepository {

    private static final String LOCK_NOT_AVAILABLE = "55P03";

    private final JdbcClient jdbc;

    public IdempotencyKeyRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void setLockTimeoutForCurrentTransaction(Duration timeout) {
        jdbc.sql("SELECT set_config('lock_timeout', :timeout, true)")
            .param("timeout", timeout.toMillis() + "ms")
            .query(String.class).single();
    }

    public boolean reserve(UUID merchantId, String key, byte[] requestHash, UUID paymentId, Instant createdAt) {
        try {
            int inserted = jdbc.sql("""
                    INSERT INTO idempotency_keys (merchant_id, idempotency_key, request_hash, payment_id, created_at)
                    VALUES (:merchantId, :key, :requestHash, :paymentId, :createdAt)
                    ON CONFLICT (merchant_id, idempotency_key) DO NOTHING
                    """)
                .param("merchantId", merchantId)
                .param("key", key)
                .param("requestHash", requestHash)
                .param("paymentId", paymentId)
                .param("createdAt", OffsetDateTime.ofInstant(createdAt, ZoneOffset.UTC))
                .update();
            return inserted == 1;
        } catch (DataAccessException e) {
            if (isLockNotAvailable(e)) {
                throw new IdempotencyKeyInUseException(key, e);
            }
            throw e;
        }
    }

    public Optional<StoredIdempotencyKey> find(UUID merchantId, String key) {
        return jdbc.sql("""
                SELECT request_hash, payment_id, response_status, response_body
                FROM idempotency_keys
                WHERE merchant_id = :merchantId AND idempotency_key = :key
                """)
            .param("merchantId", merchantId)
            .param("key", key)
            .query((rs, rowNum) -> new StoredIdempotencyKey(
                rs.getBytes("request_hash"),
                rs.getObject("payment_id", UUID.class),
                rs.getObject("response_status", Integer.class),
                rs.getString("response_body")))
            .optional();
    }

    public void saveResponse(UUID merchantId, String key, int status, String body) {
        int updated = jdbc.sql("""
                UPDATE idempotency_keys
                SET response_status = :status, response_body = CAST(:body AS json)
                WHERE merchant_id = :merchantId AND idempotency_key = :key AND response_status IS NULL
                """)
            .param("status", status)
            .param("body", body)
            .param("merchantId", merchantId)
            .param("key", key)
            .update();
        if (updated != 1) {
            throw new IllegalStateException("Expected to save the response of one reserved idempotency key, updated "
                + updated);
        }
    }

    private static boolean isLockNotAvailable(DataAccessException e) {
        return NestedExceptionUtils.getMostSpecificCause(e) instanceof SQLException sql
            && LOCK_NOT_AVAILABLE.equals(sql.getSQLState());
    }
}
