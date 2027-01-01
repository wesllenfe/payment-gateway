package io.github.wesllenfe.riskservice.events;

public final class Topics {

    public static final String PAYMENTS_CREATED = "payments.created.v1";
    public static final String PAYMENTS_CREATED_DLT = PAYMENTS_CREATED + ".dlt";
    public static final String RISK_DECISIONS = "risk.decisions.v1";

    private Topics() {
    }
}
