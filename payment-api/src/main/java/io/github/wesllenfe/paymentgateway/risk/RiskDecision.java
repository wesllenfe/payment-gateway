package io.github.wesllenfe.paymentgateway.risk;

import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

public record RiskDecision(Set<DeclineReason> reasons) {

    public RiskDecision {
        reasons = Collections.unmodifiableSet(copyOf(reasons));
    }

    public boolean approved() {
        return reasons.isEmpty();
    }

    private static EnumSet<DeclineReason> copyOf(Collection<DeclineReason> reasons) {
        EnumSet<DeclineReason> copy = EnumSet.noneOf(DeclineReason.class);
        copy.addAll(reasons);
        return copy;
    }
}
