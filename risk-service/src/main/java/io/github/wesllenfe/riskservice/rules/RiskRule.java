package io.github.wesllenfe.riskservice.rules;

import java.util.Optional;

public interface RiskRule {

    Optional<DeclineReason> check(RiskRequest request);
}
