package io.github.wesllenfe.riskservice.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import io.github.wesllenfe.riskservice.KafkaTestContainer;
import io.github.wesllenfe.riskservice.rules.DeclineReason;
import io.github.wesllenfe.riskservice.rules.RiskDecision;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.JsonNodeType;

@SpringBootTest
@ContextConfiguration(initializers = KafkaTestContainer.class)
class EventContractTest {

    @Autowired
    JsonMapper jsonMapper;

    @Test
    void readsThePaymentCreatedExampleProducedByPaymentApi() throws IOException {
        JsonNode example = read("/contracts/payments.created.v1.json");

        PaymentCreatedEvent event = jsonMapper.treeToValue(example, PaymentCreatedEvent.class);

        event.validate(example.get("paymentId").asString());
        assertThat(event.amountInCents()).isEqualTo(example.get("amountInCents").asLong());
        assertThat(event.createdAt()).hasToString(example.get("createdAt").asString());
    }

    @Test
    void writesDecisionsWithTheSameShapeAsTheExampleReadByPaymentApi() throws IOException {
        JsonNode example = read("/contracts/risk.decisions.v1.json");
        PaymentCreatedEvent source = jsonMapper.treeToValue(read("/contracts/payments.created.v1.json"),
            PaymentCreatedEvent.class);

        JsonNode produced = jsonMapper.valueToTree(RiskDecisionEvent.of(source,
            new RiskDecision(Set.of(DeclineReason.CURRENCY_NOT_SUPPORTED))));

        assertThat(shape(produced)).isEqualTo(shape(example));
        assertThat(produced).isEqualTo(example);
    }

    private JsonNode read(String path) throws IOException {
        try (InputStream in = getClass().getResourceAsStream(path)) {
            return jsonMapper.readTree(in);
        }
    }

    private static Map<String, JsonNodeType> shape(JsonNode node) {
        Map<String, JsonNodeType> shape = new TreeMap<>();
        node.properties().forEach(entry -> shape.put(entry.getKey(), entry.getValue().getNodeType()));
        return shape;
    }
}
