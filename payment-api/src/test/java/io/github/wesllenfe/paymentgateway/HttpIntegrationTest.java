package io.github.wesllenfe.paymentgateway;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

import io.github.wesllenfe.paymentgateway.merchant.ApiKeys;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.jdbc.core.simple.JdbcClient;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@ContextConfiguration(initializers = SharedContainers.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public abstract class HttpIntegrationTest {

    protected final HttpClient http = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofSeconds(5))
        .build();

    @LocalServerPort
    protected int port;

    @Autowired
    protected JdbcClient jdbc;

    @Autowired
    protected JsonMapper jsonMapper;

    protected TestMerchant createMerchant() {
        String apiKey = ApiKeys.generate();
        UUID id = jdbc.sql("INSERT INTO merchants (name, api_key_hash) VALUES (:name, :hash) RETURNING id")
            .param("name", "Test Store " + UUID.randomUUID())
            .param("hash", ApiKeys.sha256(apiKey))
            .query(UUID.class).single();
        return new TestMerchant(id, apiKey);
    }

    protected HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .timeout(Duration.ofSeconds(30));
    }

    protected HttpRequest createPaymentRequest(TestMerchant merchant, String idempotencyKey, String body) {
        return request("/payments")
            .header("Authorization", "Bearer " + merchant.apiKey())
            .header("Idempotency-Key", idempotencyKey)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    }

    protected HttpResponse<String> send(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    protected HttpResponse<String> get(TestMerchant merchant, String path) {
        return send(request(path).header("Authorization", "Bearer " + merchant.apiKey()).GET().build());
    }

    protected JsonNode json(HttpResponse<String> response) {
        return jsonMapper.readTree(response.body());
    }

    protected record TestMerchant(UUID id, String apiKey) {
    }
}
