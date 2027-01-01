package io.github.wesllenfe.riskservice.rules;

import java.time.Instant;
import java.util.Objects;

public record RiskRequest(long amountInCents, String currency, Instant createdAt) {

    public RiskRequest {
        Objects.requireNonNull(currency, "currency");
        Objects.requireNonNull(createdAt, "createdAt");
    }
}
