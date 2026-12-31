package io.github.wesllenfe.paymentgateway.risk;

import java.util.Optional;

public interface RiskRule {

    Optional<DeclineReason> check(RiskRequest request);
}
