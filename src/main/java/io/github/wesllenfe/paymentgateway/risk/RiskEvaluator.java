package io.github.wesllenfe.paymentgateway.risk;

public interface RiskEvaluator {

    RiskDecision evaluate(RiskRequest request);
}
