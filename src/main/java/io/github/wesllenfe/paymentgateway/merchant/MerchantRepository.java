package io.github.wesllenfe.paymentgateway.merchant;

import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class MerchantRepository {

    private final JdbcClient jdbc;

    public MerchantRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<AuthenticatedMerchant> findByApiKeyHash(byte[] apiKeyHash) {
        return jdbc.sql("SELECT id, name FROM merchants WHERE api_key_hash = :hash")
            .param("hash", apiKeyHash)
            .query((rs, rowNum) -> new AuthenticatedMerchant(rs.getObject("id", UUID.class), rs.getString("name")))
            .optional();
    }
}
