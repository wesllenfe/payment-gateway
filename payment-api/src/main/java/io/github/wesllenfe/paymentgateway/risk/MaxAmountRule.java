package io.github.wesllenfe.paymentgateway.risk;

import java.util.Objects;
import java.util.Optional;

public final class MaxAmountRule implements RiskRule {

    private final String currency;
    private final long maxAmountInCents;

    public MaxAmountRule(String currency, long maxAmountInCents) {
        this.currency = Objects.requireNonNull(currency, "currency");
        this.maxAmountInCents = maxAmountInCents;
    }

    @Override
    public Optional<DeclineReason> check(RiskRequest request) {
        if (!currency.equals(request.currency()) || request.amountInCents() <= maxAmountInCents) {
            return Optional.empty();
        }
        return Optional.of(DeclineReason.AMOUNT_ABOVE_LIMIT);
    }
}
