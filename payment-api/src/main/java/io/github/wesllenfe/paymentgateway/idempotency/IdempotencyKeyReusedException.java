package io.github.wesllenfe.paymentgateway.idempotency;

public class IdempotencyKeyReusedException extends RuntimeException {

    public IdempotencyKeyReusedException(String key) {
        super("Idempotency key '" + key + "' was already used with a different request body");
    }
}
