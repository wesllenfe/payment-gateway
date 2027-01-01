package io.github.wesllenfe.paymentgateway.risk;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

public final class CompositeRiskEvaluator implements RiskEvaluator {

    private static final String BRL = "BRL";

    private final List<RiskRule> rules;

    public CompositeRiskEvaluator(List<RiskRule> rules) {
        this.rules = List.copyOf(rules);
        if (this.rules.isEmpty()) {
            throw new IllegalArgumentException("At least one risk rule is required");
        }
    }

    public static CompositeRiskEvaluator standard() {
        return new CompositeRiskEvaluator(List.of(
            new SupportedCurrencyRule(BRL),
            new MaxAmountRule(BRL, 500_000),
            new NightAmountRule(BRL, 100_000, ZoneId.of("America/Sao_Paulo"),
                LocalTime.MIDNIGHT, LocalTime.of(6, 0))
        ));
    }

    @Override
    public RiskDecision evaluate(RiskRequest request) {
        return new RiskDecision(rules.stream()
            .map(rule -> rule.check(request))
            .flatMap(Optional::stream)
            .collect(Collectors.toSet()));
    }
}
