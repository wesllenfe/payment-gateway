package io.github.wesllenfe.paymentgateway.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeType;

class PaymentCreatedContractTest extends HttpIntegrationTest {

    @Test
    void outboxPayloadHasTheSameShapeAsTheSharedExample() throws IOException {
        TestMerchant merchant = createMerchant();
        HttpResponse<String> response = send(createPaymentRequest(merchant, UUID.randomUUID().toString(),
            "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"));
        UUID paymentId = UUID.fromString(json(response).get("id").asString());

        JsonNode produced = jsonMapper.readTree(jdbc.sql("SELECT payload::text FROM outbox_events WHERE aggregate_id = :id")
            .param("id", paymentId).query(String.class).single());

        assertThat(shape(produced)).isEqualTo(shape(example()));
        PaymentCreatedEvent parsed = jsonMapper.treeToValue(produced, PaymentCreatedEvent.class);
        assertThat(parsed.paymentId()).isEqualTo(paymentId);
    }

    private JsonNode example() throws IOException {
        try (InputStream in = getClass().getResourceAsStream("/contracts/payments.created.v1.json")) {
            return jsonMapper.readTree(in);
        }
    }

    private static Map<String, JsonNodeType> shape(JsonNode node) {
        Map<String, JsonNodeType> shape = new TreeMap<>();
        node.properties().forEach(entry -> shape.put(entry.getKey(), entry.getValue().getNodeType()));
        return shape;
    }
}
