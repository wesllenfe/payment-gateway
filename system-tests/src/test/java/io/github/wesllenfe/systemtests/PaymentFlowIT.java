package io.github.wesllenfe.systemtests;

import static io.github.wesllenfe.systemtests.SystemUnderTest.KAFKA;
import static io.github.wesllenfe.systemtests.SystemUnderTest.createMerchant;
import static io.github.wesllenfe.systemtests.SystemUnderTest.createPayment;
import static io.github.wesllenfe.systemtests.SystemUnderTest.getPayment;
import static io.github.wesllenfe.systemtests.SystemUnderTest.json;
import static io.github.wesllenfe.systemtests.SystemUnderTest.outboxEventSent;
import static io.github.wesllenfe.systemtests.SystemUnderTest.riskService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;

class PaymentFlowIT {

    private static final Duration DECISION_TIMEOUT = Duration.ofSeconds(120);

    @BeforeAll
    static void startSystem() throws Exception {
        SystemUnderTest.start();
    }

    @BeforeEach
    void riskServiceIsRunning() throws Exception {
        if (!riskService.isAlive()) {
            riskService.start();
        }
    }

    @Test
    void paymentIsCreatedPendingAndDecidedByTheRiskServiceProcess() throws Exception {
        String apiKey = createMerchant();
        String key = UUID.randomUUID().toString();

        HttpResponse<String> approved = createPayment(apiKey, key, 1500, "BRL");
        HttpResponse<String> declined = createPayment(apiKey, UUID.randomUUID().toString(), 1500, "USD");

        assertThat(approved.statusCode()).isEqualTo(201);
        assertThat(json(approved.body()).get("status").asString()).isEqualTo("PENDING");
        String approvedId = json(approved.body()).get("id").asString();
        String declinedId = json(declined.body()).get("id").asString();
        await().atMost(DECISION_TIMEOUT).pollInterval(Duration.ofMillis(500)).untilAsserted(() -> {
            assertThat(getPayment(apiKey, approvedId).get("status").asString()).isEqualTo("APPROVED");
            assertThat(getPayment(apiKey, declinedId).get("status").asString()).isEqualTo("DECLINED");
        });
        assertThat(getPayment(apiKey, declinedId).get("declineReasons").get(0).asString())
            .isEqualTo("CURRENCY_NOT_SUPPORTED");

        HttpResponse<String> replay = createPayment(apiKey, key, 1500, "BRL");
        assertThat(replay.statusCode()).isEqualTo(201);
        assertThat(replay.headers().firstValue("Idempotent-Replayed")).contains("true");
        assertThat(replay.body()).isEqualTo(approved.body());
    }

    @Test
    void paymentStaysPendingWhileTheRiskServiceIsDownAndIsDecidedWhenItComesBack() throws Exception {
        String apiKey = createMerchant();
        riskService.kill();
        assertThat(riskService.isAlive()).isFalse();

        HttpResponse<String> response = createPayment(apiKey, UUID.randomUUID().toString(), 1500, "BRL");

        assertThat(response.statusCode()).isEqualTo(201);
        String paymentId = json(response.body()).get("id").asString();
        await().atMost(Duration.ofSeconds(30)).until(() -> outboxEventSent(paymentId));
        Thread.sleep(Duration.ofSeconds(5));
        assertThat(getPayment(apiKey, paymentId).get("status").asString()).isEqualTo("PENDING");

        riskService.start();

        await().atMost(DECISION_TIMEOUT).pollInterval(Duration.ofMillis(500)).untilAsserted(() ->
            assertThat(getPayment(apiKey, paymentId).get("status").asString()).isEqualTo("APPROVED"));
    }

    @Test
    void paymentIsAcceptedWhileKafkaIsDownAndDecidedWhenKafkaComesBack() throws Exception {
        String apiKey = createMerchant();
        String paymentId;
        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            HttpResponse<String> response = createPayment(apiKey, UUID.randomUUID().toString(), 1500, "BRL");

            assertThat(response.statusCode()).isEqualTo(201);
            paymentId = json(response.body()).get("id").asString();
            Thread.sleep(Duration.ofSeconds(3));
            assertThat(outboxEventSent(paymentId)).isFalse();
        } finally {
            KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        await().atMost(DECISION_TIMEOUT).pollInterval(Duration.ofMillis(500)).untilAsserted(() -> {
            JsonNode payment = getPayment(apiKey, paymentId);
            assertThat(payment.get("status").asString()).isEqualTo("APPROVED");
        });
    }
}
