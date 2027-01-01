package io.github.wesllenfe.systemtests;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

final class SystemUnderTest {

    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse("postgres:18.7-alpine"));
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:4.4.0"));

    private static final HttpClient HTTP = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofSeconds(5))
        .build();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    static ServiceProcess paymentApi;
    static ServiceProcess riskService;
    static int paymentApiPort;

    private SystemUnderTest() {
    }

    static synchronized void start() throws Exception {
        if (paymentApi != null) {
            return;
        }
        POSTGRES.start();
        KAFKA.start();
        Path workDirectory = Path.of(System.getProperty("workDirectory", "target/system-tests"));
        paymentApiPort = freePort();
        paymentApi = new ServiceProcess("payment-api", Path.of(System.getProperty("paymentApiJar")), List.of(
            "--server.port=" + paymentApiPort,
            "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
            "--spring.datasource.username=" + POSTGRES.getUsername(),
            "--spring.datasource.password=" + POSTGRES.getPassword(),
            "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers()),
            "Started PaymentGatewayApplication", workDirectory);
        riskService = new ServiceProcess("risk-service", Path.of(System.getProperty("riskServiceJar")), List.of(
            "--server.port=" + freePort(),
            "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers()),
            "Started RiskServiceApplication", workDirectory);
        paymentApi.start();
        riskService.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                riskService.kill();
                paymentApi.kill();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }

    static String createMerchant() throws SQLException {
        byte[] secret = new byte[32];
        new SecureRandom().nextBytes(secret);
        String apiKey = "sk_" + Base64.getUrlEncoder().withoutPadding().encodeToString(secret);
        try (Connection connection = database();
             PreparedStatement insert = connection.prepareStatement(
                 "INSERT INTO merchants (name, api_key_hash) VALUES (?, ?)")) {
            insert.setString(1, "System Test Store " + UUID.randomUUID());
            insert.setBytes(2, sha256(apiKey));
            insert.executeUpdate();
        }
        return apiKey;
    }

    static HttpResponse<String> createPayment(String apiKey, String idempotencyKey, long amountInCents,
                                              String currency) throws IOException, InterruptedException {
        return createPayment(apiKey, idempotencyKey, amountInCents, currency, null);
    }

    static HttpResponse<String> createPayment(String apiKey, String idempotencyKey, long amountInCents,
                                              String currency, String traceParent)
            throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl() + "/payments"));
        if (traceParent != null) {
            request.header("traceparent", traceParent);
        }
        return HTTP.send(request
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + apiKey)
                .header("Idempotency-Key", idempotencyKey)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"amountInCents\": " + amountInCents + ", \"currency\": \"" + currency + "\"}"))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    }

    static JsonNode getPayment(String apiKey, String paymentId) throws IOException, InterruptedException {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(baseUrl() + "/payments/" + paymentId))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + apiKey)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("GET /payments/" + paymentId + " returned " + response.statusCode());
        }
        return json(response.body());
    }

    static JsonNode json(String body) {
        return JSON.readTree(body);
    }

    static boolean outboxEventSent(String paymentId) throws SQLException {
        try (Connection connection = database();
             PreparedStatement query = connection.prepareStatement(
                 "SELECT sent_at IS NOT NULL FROM outbox_events WHERE aggregate_id = ?")) {
            query.setObject(1, UUID.fromString(paymentId));
            try (ResultSet result = query.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    private static Connection database() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static String baseUrl() {
        return "http://localhost:" + paymentApiPort;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
