package io.github.wesllenfe.paymentgateway.risk;

import static io.github.wesllenfe.paymentgateway.risk.DeclineReason.NIGHT_AMOUNT_ABOVE_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Instant;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class CompositeRiskEvaluatorTest {

    private static final Instant NOON_SAO_PAULO = Instant.parse("2026-12-31T15:00:00Z");

    private final RiskEvaluator evaluator = CompositeRiskEvaluator.standard();

    @ParameterizedTest(name = "{0} {1} at {2} -> [{3}]")
    @CsvSource(delimiter = '|', textBlock = """
        500000 | BRL | 2026-12-31T12:00-03:00                  |
        500001 | BRL | 2026-12-31T12:00-03:00                  | AMOUNT_ABOVE_LIMIT
        100000 | BRL | 2026-12-31T03:00-03:00                  |
        100001 | BRL | 2026-12-31T03:00-03:00                  | NIGHT_AMOUNT_ABOVE_LIMIT
        100001 | BRL | 2026-12-30T23:59:59.999999999-03:00     |
        100001 | BRL | 2026-12-31T00:00-03:00                  | NIGHT_AMOUNT_ABOVE_LIMIT
        100001 | BRL | 2026-12-31T05:59:59.999999999-03:00     | NIGHT_AMOUNT_ABOVE_LIMIT
        100001 | BRL | 2026-12-31T06:00-03:00                  |
        500001 | BRL | 2026-12-31T03:00-03:00                  | AMOUNT_ABOVE_LIMIT NIGHT_AMOUNT_ABOVE_LIMIT
        100    | USD | 2026-12-31T12:00-03:00                  | CURRENCY_NOT_SUPPORTED
        500001 | USD | 2026-12-31T03:00-03:00                  | CURRENCY_NOT_SUPPORTED
        """)
    void appliesStandardPolicyAtExactLimits(long amountInCents, String currency,
                                            OffsetDateTime createdAt, String expectedReasons) {
        RiskDecision decision = evaluator.evaluate(
            new RiskRequest(amountInCents, currency, createdAt.toInstant()));

        assertThat(decision.reasons()).containsExactlyInAnyOrderElementsOf(parse(expectedReasons));
        assertThat(decision.approved()).isEqualTo(expectedReasons == null);
    }

    @Test
    void convertsUtcInstantToSaoPauloTime() {
        Instant midnightSaoPaulo = Instant.parse("2026-12-31T03:00:00Z");

        RiskDecision decision = evaluator.evaluate(new RiskRequest(100_001, "BRL", midnightSaoPaulo));

        assertThat(decision.reasons()).containsExactly(NIGHT_AMOUNT_ABOVE_LIMIT);
    }

    @Test
    void returnsSameDecisionWhenReevaluated() {
        RiskRequest request = new RiskRequest(500_001, "BRL", NOON_SAO_PAULO);

        assertThat(evaluator.evaluate(request)).isEqualTo(evaluator.evaluate(request));
    }

    @Test
    void rejectsEmptyRuleList() {
        assertThatIllegalArgumentException()
            .isThrownBy(() -> new CompositeRiskEvaluator(List.of()))
            .withMessage("At least one risk rule is required");
    }

    @Test
    void rejectsNightWindowCrossingMidnight() {
        assertThatIllegalArgumentException().isThrownBy(() -> new NightAmountRule(
            "BRL", 100_000, ZoneId.of("America/Sao_Paulo"), LocalTime.of(22, 0), LocalTime.of(6, 0)));
    }

    private static Set<DeclineReason> parse(String reasons) {
        if (reasons == null) {
            return Set.of();
        }
        return Arrays.stream(reasons.trim().split("\\s+"))
            .map(DeclineReason::valueOf)
            .collect(Collectors.toSet());
    }
}
