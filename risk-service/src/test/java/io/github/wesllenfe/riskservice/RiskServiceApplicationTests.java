package io.github.wesllenfe.riskservice;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;

@SpringBootTest
@ContextConfiguration(initializers = KafkaTestContainer.class)
class RiskServiceApplicationTests {

    @Test
    void contextLoads() {
    }
}
