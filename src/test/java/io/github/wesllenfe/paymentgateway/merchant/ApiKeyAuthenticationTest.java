package io.github.wesllenfe.paymentgateway.merchant;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;

import io.github.wesllenfe.paymentgateway.HttpIntegrationTest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ApiKeyAuthenticationTest extends HttpIntegrationTest {

    @Test
    void rejectsRequestWithoutAuthorizationHeader() {
        HttpResponse<String> response = send(request("/payments").GET().build());

        assertUnauthorized(response);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Bearer sk_unknown", "Bearer ", "Basic dXNlcjpwYXNz", "sk_without_scheme"})
    void rejectsInvalidCredentials(String authorization) {
        HttpResponse<String> response = send(request("/payments").header("Authorization", authorization).GET().build());

        assertUnauthorized(response);
    }

    @Test
    void letsKnownMerchantThroughTheFilter() {
        TestMerchant merchant = createMerchant();

        HttpResponse<String> response = get(merchant, "/payments");

        assertThat(response.statusCode()).isNotEqualTo(401);
    }

    @Test
    void doesNotProtectPathsOutsidePayments() {
        HttpResponse<String> response = send(request("/paymentsx").GET().build());

        assertThat(response.statusCode()).isEqualTo(404);
    }

    private void assertUnauthorized(HttpResponse<String> response) {
        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(response.headers().firstValue("WWW-Authenticate")).contains("Bearer");
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("application/problem+json"));
        assertThat(json(response).get("status").asInt()).isEqualTo(401);
    }
}
