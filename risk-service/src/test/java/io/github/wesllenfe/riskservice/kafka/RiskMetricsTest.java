package io.github.wesllenfe.riskservice.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.UUID;

import io.github.wesllenfe.riskservice.KafkaTestContainer;
import io.github.wesllenfe.riskservice.events.Topics;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ContextConfiguration;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ContextConfiguration(initializers = KafkaTestContainer.class)
class RiskMetricsTest {

    private final HttpClient http = HttpClient.newHttpClient();

    @LocalServerPort
    int port;

    @Test
    void countsPublishedDecisionsAndDeadLetters() throws Exception {
        double approvedBefore = metric("risk_decisions_total{", "decision=\"APPROVED\"");
        double deadBefore = metric("kafka_dead_letters_total{", "topic=\"payments.created.v1\"");
        UUID paymentId = UUID.randomUUID();

        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), """
            {"eventId":"%s","paymentId":"%s","amountInCents":1500,"currency":"BRL","createdAt":"2027-01-01T15:00:00Z"}
            """.formatted(UUID.randomUUID(), paymentId).strip());
        KafkaTestContainer.send(Topics.PAYMENTS_CREATED, paymentId.toString(), "{not json");

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(metric("risk_decisions_total{", "decision=\"APPROVED\"")).isEqualTo(approvedBefore + 1);
            assertThat(metric("kafka_dead_letters_total{", "topic=\"payments.created.v1\"")).isEqualTo(deadBefore + 1);
        });
    }

    private double metric(String prefix, String label) throws Exception {
        HttpResponse<String> response = http.send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/prometheus")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return Arrays.stream(response.body().split("\n"))
            .filter(line -> line.startsWith(prefix) && line.contains(label))
            .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)))
            .sum();
    }
}
