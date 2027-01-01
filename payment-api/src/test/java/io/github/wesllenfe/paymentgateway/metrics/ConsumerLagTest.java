package io.github.wesllenfe.paymentgateway.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;
import io.github.wesllenfe.paymentgateway.PrometheusScrape;
import io.github.wesllenfe.paymentgateway.SharedContainers;
import io.github.wesllenfe.paymentgateway.events.Topics;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class ConsumerLagTest extends HttpIntegrationTest {

    private static final String RISK_GROUP = "risk-service";
    private static final Map<String, String> RISK_LAG = Map.of("group", RISK_GROUP, "topic", Topics.PAYMENTS_CREATED);

    @Autowired
    ConsumerLagMonitor monitor;

    @Test
    void lagGrowsWhileTheRiskServiceGroupDoesNotConsumeAndDropsWhenItCatchesUp() throws Exception {
        TestMerchant merchant = createMerchant();
        commitRiskServiceGroupToTheEnd();
        monitor.refresh();
        assertThat(scrape().valueOrZero("kafka_consumer_group_lag", RISK_LAG)).isZero();

        for (int i = 0; i < 3; i++) {
            send(createPaymentRequest(merchant, UUID.randomUUID().toString(), "{\"amountInCents\": 1500, \"currency\": \"BRL\"}"));
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            monitor.refresh();
            assertThat(scrape().valueOrZero("kafka_consumer_group_lag", RISK_LAG)).isEqualTo(3);
        });

        commitRiskServiceGroupToTheEnd();
        monitor.refresh();
        assertThat(scrape().valueOrZero("kafka_consumer_group_lag", RISK_LAG)).isZero();
        assertThat(scrape().value("kafka_consumer_group_lag",
            Map.of("group", "payment-api", "topic", Topics.RISK_DECISIONS))).isPresent();
    }

    private void commitRiskServiceGroupToTheEnd() throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                SharedContainers.kafka().getBootstrapServers()))) {
            List<TopicPartition> partitions = admin.describeTopics(List.of(Topics.PAYMENTS_CREATED)).allTopicNames()
                .get().get(Topics.PAYMENTS_CREATED).partitions().stream()
                .map(info -> new TopicPartition(Topics.PAYMENTS_CREATED, info.partition()))
                .toList();
            Map<TopicPartition, OffsetAndMetadata> ends = admin.listOffsets(partitions.stream()
                    .collect(Collectors.toMap(partition -> partition, partition -> OffsetSpec.latest())))
                .all().get().entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> new OffsetAndMetadata(entry.getValue().offset())));
            admin.alterConsumerGroupOffsets(RISK_GROUP, ends).all().get();
        }
    }

    private PrometheusScrape scrape() {
        return new PrometheusScrape(send(request("/actuator/prometheus").GET().build()).body());
    }
}
