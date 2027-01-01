package io.github.wesllenfe.paymentgateway.risk;

import java.util.Objects;
import java.util.Optional;

public final class SupportedCurrencyRule implements RiskRule {

    private final String currency;

    public SupportedCurrencyRule(String currency) {
        this.currency = Objects.requireNonNull(currency, "currency");
    }

    @Override
    public Optional<DeclineReason> check(RiskRequest request) {
        return currency.equals(request.currency())
            ? Optional.empty()
            : Optional.of(DeclineReason.CURRENCY_NOT_SUPPORTED);
    }
}
