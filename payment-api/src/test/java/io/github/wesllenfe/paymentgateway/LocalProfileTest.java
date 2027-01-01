package io.github.wesllenfe.paymentgateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;

@ContextConfiguration(initializers = SharedContainers.class)
@SpringBootTest(properties = SharedContainers.DATABASE_PROPERTY + "=local_profile")
@ActiveProfiles("local")
class LocalProfileTest {

    @Autowired
    JdbcClient jdbc;

    @Test
    void seedsSampleMerchantsWithHashedKeys() {
        List<String> merchants = jdbc.sql("""
                SELECT name || ':' || encode(api_key_hash, 'hex')
                FROM merchants WHERE name LIKE 'Local Store%' ORDER BY name
                """)
            .query(String.class).list();

        assertThat(merchants).containsExactly(
            "Local Store A:fd7f1b2f33389762f59bb752160ce08ba91053a8e835bf0a636c7f7b94106dbf",
            "Local Store B:37fae75b78807e505bf8e4e4b8f9060e0b6e1e5b83efb5e819b03723607cd91a");
    }
}
