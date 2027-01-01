package io.github.wesllenfe.systemtests;

import static io.github.wesllenfe.systemtests.SystemUnderTest.KAFKA;
import static io.github.wesllenfe.systemtests.SystemUnderTest.createMerchant;
import static io.github.wesllenfe.systemtests.SystemUnderTest.createPayment;
import static io.github.wesllenfe.systemtests.SystemUnderTest.getPayment;
import static io.github.wesllenfe.systemtests.SystemUnderTest.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class TracingIT {

    @BeforeAll
    static void startSystem() throws Exception {
        SystemUnderTest.start();
        if (!SystemUnderTest.riskService.isAlive()) {
            SystemUnderTest.riskService.start();
        }
    }

    @Test
    void oneTraceGoesFromTheRequestThroughTheOutboxAndKafkaToTheAppliedDecision() throws Exception {
        String traceId = HexFormat.of().formatHex(randomBytes(16));
        String apiKey = createMerchant();

        String paymentId = json(createPayment(apiKey, UUID.randomUUID().toString(), 1500, "BRL",
            "00-" + traceId + "-" + HexFormat.of().formatHex(randomBytes(8)) + "-01").body()).get("id").asString();

        await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(500)).untilAsserted(() ->
            assertThat(getPayment(apiKey, paymentId).get("status").asString()).isEqualTo("APPROVED"));
        assertThat(headersOf("payments.created.v1", paymentId)).isNotEmpty()
            .allSatisfy(traceParent -> assertThat(traceParent).startsWith("00-" + traceId + "-"));
        assertThat(headersOf("risk.decisions.v1", paymentId)).isNotEmpty()
            .allSatisfy(traceParent -> assertThat(traceParent).startsWith("00-" + traceId + "-"));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(SystemUnderTest.paymentApi.output().lines()
            .filter(line -> line.contains("to payment " + paymentId) && line.contains("Applied APPROVED decision")))
            .singleElement().satisfies(line -> assertThat(line).contains("[" + traceId + "-")));
    }

    private static List<String> headersOf(String topic, String key) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "trace-reader-" + UUID.randomUUID(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false))) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10)).stream()
                .map(info -> new TopicPartition(topic, info.partition()))
                .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<String> headers = new ArrayList<>();
            Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
            while (headers.isEmpty() && Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key()) && record.headers().lastHeader("traceparent") != null) {
                        headers.add(new String(record.headers().lastHeader("traceparent").value(),
                            StandardCharsets.UTF_8));
                    }
                }
            }
            return headers;
        }
    }

    private static byte[] randomBytes(int size) {
        byte[] bytes = new byte[size];
        ThreadLocalRandom.current().nextBytes(bytes);
        return bytes;
    }
}
