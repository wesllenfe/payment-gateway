package io.github.wesllenfe.paymentgateway.decision;

import io.github.wesllenfe.paymentgateway.events.RiskDecisionEvent;

record TracedDecision(RiskDecisionEvent decision, String traceParent) {
}
