package io.github.wesllenfe.riskservice.rules;

public interface RiskEvaluator {

    RiskDecision evaluate(RiskRequest request);
}
