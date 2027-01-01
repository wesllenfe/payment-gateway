package io.github.wesllenfe.paymentgateway.risk;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Objects;
import java.util.Optional;

public final class NightAmountRule implements RiskRule {

    private final String currency;
    private final long maxAmountInCents;
    private final ZoneId zone;
    private final LocalTime startInclusive;
    private final LocalTime endExclusive;

    public NightAmountRule(String currency, long maxAmountInCents, ZoneId zone,
                           LocalTime startInclusive, LocalTime endExclusive) {
        this.currency = Objects.requireNonNull(currency, "currency");
        this.maxAmountInCents = maxAmountInCents;
        this.zone = Objects.requireNonNull(zone, "zone");
        this.startInclusive = Objects.requireNonNull(startInclusive, "startInclusive");
        this.endExclusive = Objects.requireNonNull(endExclusive, "endExclusive");
        if (!startInclusive.isBefore(endExclusive)) {
            throw new IllegalArgumentException(
                "Night window must not cross midnight: " + startInclusive + " to " + endExclusive);
        }
    }

    @Override
    public Optional<DeclineReason> check(RiskRequest request) {
        if (!currency.equals(request.currency()) || request.amountInCents() <= maxAmountInCents) {
            return Optional.empty();
        }
        LocalTime localTime = request.createdAt().atZone(zone).toLocalTime();
        boolean night = !localTime.isBefore(startInclusive) && localTime.isBefore(endExclusive);
        return night ? Optional.of(DeclineReason.NIGHT_AMOUNT_ABOVE_LIMIT) : Optional.empty();
    }
}
