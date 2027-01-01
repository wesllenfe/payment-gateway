package io.github.wesllenfe.paymentgateway.events;

public final class Topics {

    public static final String PAYMENTS_CREATED = "payments.created.v1";
    public static final String RISK_DECISIONS = "risk.decisions.v1";
    public static final String RISK_DECISIONS_DLT = RISK_DECISIONS + ".dlt";

    private Topics() {
    }
}
